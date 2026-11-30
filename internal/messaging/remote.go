package messaging

import (
	"context"
	"errors"
	"strings"
	"time"
)

// Federation: seat@instance addresses reach seats on other seat hosts. The router knows only a
// Remote (its own instance name, which instances are peers, and a way to forward one message);
// the transport and the peer list live with the host.

// ErrUnreachable wraps a Remote.Forward error that certainly did not reach the peer (it could not
// be connected to). Any other error is an unknown outcome: the attempt may have landed.
var ErrUnreachable = errors.New("peer unreachable")

// Envelope is one message on its way to another host.
type Envelope struct {
	Key     string `json:"key"`  // idempotency key, stable across retries
	ID      string `json:"id"`   // the sending host's message id (the receiver keeps it as Origin)
	From    string `json:"from"` // the sender's bare seat id; the receiver adds the instance it authenticated
	To      string `json:"to"`   // the recipient's seat id on the receiving host
	Text    string `json:"text"`
	Ref     string `json:"ref,omitempty"`
	ReplyTo string `json:"reply_to,omitempty"` // an id in the receiving host's log
	Hop     int    `json:"hop"`                // answers in a row between the two seats
	Depth   int    `json:"depth,omitempty"`    // links in the chain; absent from a host that predates it (its hop is the depth)
	Chain   string `json:"chain,omitempty"`
	// ToSession is the recipient session on the receiving host when the sender named one; the
	// receiver delivers there or nowhere. Empty: the receiver routes it (reply_to, or the seat's
	// only open, assigned session). A receiver that predates session routing ignores it.
	ToSession string `json:"to_session,omitempty"`
}

// Remote is the router's view of other seat hosts.
type Remote interface {
	// Instance is this host's own instance name: seat@<it> is the local seat.
	Instance() string
	// Peer reports whether the instance is in this host's peer list.
	Peer(instance string) bool
	// Forward hands one message to the peer and returns its answer (delivered, queued, held or
	// refused, with the peer's message id). A retry with the same Key must not deliver twice.
	Forward(ctx context.Context, instance string, e Envelope) (Result, error)
}

// SetRemote turns federation on. Without it, an address with '@' is just an unknown seat.
func (r *Router) SetRemote(rm Remote) { r.remote = rm }

func (r *Router) replayWindow() time.Duration { return time.Duration(r.cfg.ReplayHours) * time.Hour }

// replayEndedLocked settles a message still waiting to go to another host once the replay window
// has passed since its first attempt: unknown if an attempt may have landed (a batch key is set),
// refused peer_unreachable if none can have. It reports whether it settled m.
func (r *Router) replayEndedLocked(m *Message, now time.Time) bool {
	// Wall clock, not Go's monotonic reading (Round(0) drops it): the monotonic clock stops while
	// the machine is suspended, so a sender that slept would undercount W and could send a key
	// after W real hours, past the receiver's record of it.
	if !waiting(m) || r.remoteInstance(m.To) == "" || m.FirstTry.IsZero() || now.Round(0).Sub(m.FirstTry.Round(0)) < r.replayWindow() {
		return false
	}
	if m.Batch != "" {
		m.Status, m.Reason = StatusUnknown, ReasonDeliveryError
	} else {
		refuse(m, ReasonPeerUnreachable)
	}
	m.LastError = firstNonEmpty(m.LastError, "replay window ended")
	return true
}

// SplitAddr splits seat@instance; a bare seat id has no instance.
func SplitAddr(addr string) (seat, instance string) {
	seat, instance, _ = strings.Cut(addr, "@")
	return seat, instance
}

// normalize makes seat@<own instance> the bare seat id.
func (r *Router) normalize(addr string) string {
	if r.remote == nil {
		return addr
	}
	if seat, inst := SplitAddr(addr); inst != "" && inst == r.remote.Instance() {
		return seat
	}
	return addr
}

// remoteInstance is the instance of an address on another host, or "".
func (r *Router) remoteInstance(addr string) string {
	if r.remote == nil {
		return ""
	}
	_, inst := SplitAddr(addr)
	return inst
}

// forwardTarget hands the oldest waiting message for a remote address to its peer: one message
// per attempt, its batch id the idempotency key. The peer's answer is mirrored and, once the peer
// has the message (delivered, queued or held there), this router stops tracking it. Without wait
// it returns at once if an attempt for the address is in flight.
func (r *Router) forwardTarget(ctx context.Context, to string, wait bool) {
	tl := r.targetLock(to)
	if wait {
		tl.Lock()
	} else if !tl.TryLock() {
		return
	}
	defer tl.Unlock()
	now := r.now()
	r.mu.Lock()
	var m *Message
	for _, o := range r.msgs {
		if o.To == to && waiting(o) {
			m = o
			break
		}
	}
	if m == nil || m.NextTry.After(now) {
		r.mu.Unlock()
		return
	}
	if r.replayEndedLocked(m, now) { // never send a key past the window the peer remembers it for
		if err := r.saveLocked(); err != nil {
			r.log.Error("messages: save", "err", err)
		}
		r.mu.Unlock()
		return
	}
	if m.FirstTry.IsZero() {
		m.FirstTry = now // durable with the key, before the attempt
	}
	fresh := m.Batch == ""
	if fresh {
		m.Batch = newID("batch")
	}
	seat, inst := SplitAddr(to)
	env := Envelope{Key: m.Batch, ID: m.ID, From: m.From, To: seat, Text: m.Text, Ref: m.Ref, Hop: m.Hop, Depth: m.Depth, Chain: m.Chain}
	if m.Route == RouteExplicit {
		env.ToSession = m.ToSession // the session the sender named on the peer
	}
	// reply_to names an id in this log; the peer knows the message by its own id (our Origin).
	if o := r.byIDLocked(m.ReplyTo); m.ReplyTo != "" && o != nil && o.Origin != "" && o.From == m.To {
		env.ReplyTo = o.Origin
	}
	if err := r.saveLocked(); err != nil { // the key is durable before the attempt
		r.log.Error("messages: save before forwarding", "err", err)
		if fresh {
			m.Batch = ""
		}
		r.mu.Unlock()
		return
	}
	r.mu.Unlock()

	res, err := r.remote.Forward(ctx, inst, env)

	r.mu.Lock()
	defer r.mu.Unlock()
	now = r.now()
	switch {
	case err != nil:
		m.Errors++
		m.LastError = err.Error()
		m.NextTry = now.Add(time.Duration(r.cfg.RetryMillis) * time.Millisecond)
		if errors.Is(err, ErrUnreachable) && fresh {
			m.Batch = "" // nothing reached the peer: the next attempt is a fresh one
		}
		if m.Errors >= r.cfg.MaxAttempts {
			if m.Batch == "" { // no attempt can have landed
				refuse(m, ReasonPeerUnreachable)
			} else {
				m.Status, m.Reason = StatusUnknown, ReasonDeliveryError
			}
		}
	case res.Status == StatusRefused:
		m.Detail = res.Detail
		refuse(m, firstNonEmpty(res.Reason, ReasonDeliveryError))
		m.Batch, m.PeerID = "", res.ID
	default: // delivered, queued or held at the peer: it is the peer's now
		m.Status, m.Reason, m.PeerID, m.Batch, m.LastError, m.Errors = res.Status, res.Reason, res.ID, "", "", 0
		m.ToSession, m.Detail = res.Session, res.Detail // the peer's session, as it reported it (for the record)
		if m.PeerID == "" {
			m.PeerID = "?"
		}
		if res.Status == StatusDelivered {
			t := now
			m.Delivered = &t
		}
	}
	if err := r.saveLocked(); err != nil {
		r.log.Error("messages: save after forwarding", "err", err)
	}
}

// Package messaging is seat-to-seat messaging: guards, a durable message log and a router that
// delivers batches through a Deliverer. It imports nothing from the host so it can be lifted out
// (into a shared service) without a protocol change: addresses are seat ids, and with a Remote
// (remote.go) seat@instance for a seat on another host.
package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"time"
)

// Status is where a message stands. Senders see delivered, queued, held or refused.
const (
	StatusDelivered = "delivered" // handed to the recipient as turn input
	StatusQueued    = "queued"    // waiting for the recipient's run to end
	StatusHeld      = "held"      // waiting on something only the owner or the recipient's owner can change; Reason says what
	StatusRefused   = "refused"   // a guard said no; Reason says which
	StatusExpired   = "expired"   // held or queued too long; the owner sees it, agents never do
	StatusCancelled = "cancelled" // the owner cancelled it before delivery
	StatusUnknown   = "unknown"   // delivery attempts kept failing with an unknown outcome: it may have landed
)

// Refusal reasons.
const (
	ReasonHopLimit      = "hop_limit"   // two seats have answered each other too many times without the owner
	ReasonDepthLimit    = "depth_limit" // a chain of messages has gone too deep without the owner
	ReasonRateLimited   = "rate_limited"
	ReasonNoContent     = "no_content"
	ReasonTooLong       = "too_long"
	ReasonUnknownSeat   = "unknown_seat"
	ReasonSelf          = "self"
	ReasonOffline       = "offline"
	ReasonNoSender      = "no_sender"
	ReasonUnknownReply  = "unknown_reply_to"
	ReasonDeliveryError = "delivery_failed"

	// Session routing. Each message goes to one session of its recipient seat, never to whichever
	// sibling happens to be free. These are refusals at send time, and held reasons for a message
	// already waiting (its target changed while it waited).
	ReasonUnknownSession  = "unknown_session"        // no such session of that seat
	ReasonSessionClosed   = "session_closed"         // the session is archived
	ReasonUnassigned      = "session_unassigned"     // the session has had no assignment yet: no peer turns until it has
	ReasonSessionPaused   = "session_paused"         // the owner stopped the session (its queue is paused)
	ReasonSessionCrashed  = "session_crashed"        // the session's agent crashed and is not running
	ReasonAmbiguous       = "ambiguous_session"      // a seat-only send to a seat with more than one open session
	ReasonNoOpenSession   = "no_open_session"        // the seat has no open session
	ReasonWrongSession    = "reply_wrong_session"    // reply_to names a message delivered to another session of your seat
	ReasonSessionMismatch = "reply_session_mismatch" // session and reply_to name different sessions

	// Federation (seat@instance) refusals.
	ReasonUnknownPeer     = "unknown_peer"     // the instance is not in this host's peer list
	ReasonPeerNotAllowed  = "peer_not_allowed" // the peer refused this host's token: it does not list this host (or the token is wrong)
	ReasonPeerUnreachable = "peer_unreachable" // max_attempts connection failures; nothing reached the peer
	ReasonPeerRejected    = "peer_rejected"    // the peer answered the request as malformed
)

// Message is one entry in the durable log.
type Message struct {
	ID          string `json:"id"`
	From        string `json:"from"` // the verified caller; never taken from tool arguments
	FromDisplay string `json:"from_display,omitempty"`
	To          string `json:"to"`
	ToKind      string `json:"to_kind,omitempty"`
	Text        string `json:"text"`
	Ref         string `json:"ref,omitempty"`
	ReplyTo     string `json:"reply_to,omitempty"`
	// Hop counts consecutive answers between the same two seats: a message sent during a run that
	// a message from its recipient started is that message's hop + 1; a message to anyone else
	// starts at 0. Depth counts every link of the chain (the message that started the sender's run
	// + 1). An owner turn starts a new chain at 0, 0.
	Hop       int        `json:"hop"`
	Depth     int        `json:"depth"`
	Chain     string     `json:"chain"`
	Status    string     `json:"status"`
	Reason    string     `json:"reason,omitempty"`
	Created   time.Time  `json:"created_at"`
	Delivered *time.Time `json:"delivered_at,omitempty"`
	RunID     string     `json:"run_id,omitempty"`
	// Batch is set while a delivery attempt may have reached the recipient (its id is the
	// idempotency key); it is cleared when the attempt is known not to have.
	Batch     string    `json:"batch,omitempty"`
	Errors    int       `json:"errors,omitempty"` // consecutive unknown-outcome delivery errors
	NextTry   time.Time `json:"next_try,omitempty"`
	LastError string    `json:"last_error,omitempty"`
	// Federation. Origin is the sending host's id for a message from another host (a reply to
	// it carries Origin back, so reply_to resolves in the sender's log); Key is that host's
	// idempotency key. PeerID is the receiving host's id for a message handed to another host:
	// once it is set the message is no longer this router's to deliver.
	Origin string `json:"origin,omitempty"`
	Key    string `json:"key,omitempty"`
	PeerID string `json:"peer_id,omitempty"`
	// FirstTry is when the first attempt to hand the message to another host was made: no attempt
	// is made once the replay window has passed since then.
	FirstTry time.Time `json:"first_try,omitzero"`

	// Session routing. FromSession and FromRun are the sender's session and run, from the host's
	// authenticated context (never from tool arguments); with From (seat, or seat@instance) they
	// are the message's source. ToSession is the one session of To the message is for: set at send
	// time from an explicit session, from reply_to (the session that sent the original), or as the
	// seat's only open, assigned session; or later by the owner (Route). A message with a
	// ToSession is only ever delivered to that session. For a message handed to another host it is
	// the session the peer reported, for the record. Route says how ToSession was chosen.
	FromSession string `json:"from_session,omitempty"`
	FromRun     string `json:"from_run,omitempty"`
	ToSession   string `json:"to_session,omitempty"`
	Route       string `json:"route,omitempty"`
	// Detail is the actionable text behind a held or refused Reason.
	Detail string `json:"detail,omitempty"`
}

// How a message's ToSession was chosen.
const (
	RouteExplicit = "explicit" // the sender named the session
	RouteReply    = "reply"    // reply_to: the session that sent the original
	RouteSole     = "sole"     // the seat's only open session, already assigned
	RouteOwner    = "owner"    // the owner routed a held message
)

// SeatInfo is a seat as the Directory describes it.
type SeatInfo struct {
	ID      string `json:"id"`
	Display string `json:"display,omitempty"`
	Summary string `json:"summary,omitempty"`
	Kind    string `json:"kind"`  // continuity | concurrent
	State   string `json:"state"` // idle | busy | offline | no_session
}

// Kinds and states.
const (
	KindContinuity = "continuity"
	KindConcurrent = "concurrent"
	StateIdle      = "idle"
	StateBusy      = "busy"
	StateOffline   = "offline"
	StateNoSession = "no_session"
)

// Session target states (Directory.Target); anything else Target answers is a held reason.
const (
	TargetIdle = "idle" // the session can take a peer turn now
	TargetBusy = "busy" // a run is in flight, or the owner's queued input is ahead
)

// Directory resolves addresses. The host implements it over its seats.
type Directory interface {
	Seat(addr string) (SeatInfo, bool)
	Seats() []SeatInfo
	// Target is the cheap state of one session of a local seat, polled while messages for it
	// wait: TargetIdle, TargetBusy, or a held reason (ReasonUnknownSession, ReasonSessionClosed,
	// ReasonUnassigned, ReasonSessionPaused, ReasonSessionCrashed). It must not scan or touch the
	// disk.
	Target(seat, session string) string
	// Resolve picks the session a seat-only message goes to: the seat's only open session, if it
	// is assigned. Otherwise it answers "" and why: ReasonNoOpenSession, ReasonUnassigned or
	// ReasonAmbiguous (more than one open session). Never the idle one of several. It must not
	// scan or touch the disk.
	Resolve(seat string) (session, reason string)
}

// Batch is what a Deliverer delivers: one turn for one session of one recipient seat.
type Batch struct {
	ID      string // idempotency key; stable across retries of the same batch
	To      string
	Session string // the session of To; the Deliverer delivers there or nowhere
	Text    string
	Meta    json.RawMessage // under 1 KiB
	MsgIDs  []string
}

// Outcome results.
const (
	OutDelivered = "delivered"
	OutBusy      = "busy"
	OutHeld      = "held" // nothing was delivered and the session cannot take it now; Reason says why
	OutRefused   = "refused"
)

// Outcome is a Deliverer's answer. A returned error means the outcome is unknown.
type Outcome struct {
	Result string
	RunID  string
	Reason string // for OutRefused and OutHeld
}

// Deliverer hands a batch to its recipient session as one turn, never starting a session and
// never choosing another one. A retry with the same Batch.ID must not deliver twice: a batch
// already accepted answers OutDelivered whatever the session's state now.
type Deliverer interface {
	Deliver(ctx context.Context, b Batch) (Outcome, error)
}

// Caller is the verified sender: the session's seat, the session itself (replies come back to
// it) and the run it is in (for hop counting). The host fills it from the session's bearer.
type Caller struct {
	Seat    string
	Display string
	Session string
	Run     string
}

// Request is one send.
type Request struct {
	From    Caller
	To      string
	Text    string
	Ref     string
	ReplyTo string
	// Session is the recipient session the sender names (optional). Without it a reply goes to
	// the session that sent the original, and any other send to the seat's only open, assigned
	// session; otherwise it is held.
	Session string

	// Set only for a message from another host (Key non-empty). From.Seat is then
	// seat@instance, with the instance the host authenticated.
	Key    string // the sending host's idempotency key: a replay answers with that message's status
	Origin string // the sending host's id for the message
	Hop    int    // the hop carried on the wire; the larger of it and the local count applies
	Depth  int    // the depth carried on the wire; 0 from a host that predates depth (its Hop is then the depth)
	Chain  string
}

// Result is what the sender sees: the status, and the session the message is for once it is
// known (the actual destination, whatever the sender named).
type Result struct {
	ID      string `json:"id"`
	Status  string `json:"status"`
	Reason  string `json:"reason,omitempty"`
	Session string `json:"session,omitempty"`
	Detail  string `json:"detail,omitempty"`
}

// Filter selects log entries for the owner.
type Filter struct {
	Seat   string // from or to
	Status string
	Since  time.Time
}

// Config holds the guard numbers (starting values, not measured). Zero fields take defaults.
type Config struct {
	HopLimit     int `json:"hop_limit"`      // refuse a send whose hop (answers between the same two seats) would reach this
	DepthLimit   int `json:"depth_limit"`    // refuse a send whose depth (links in the chain) would reach this
	PairPerHour  int `json:"pair_per_hour"`  // per sender-recipient pair
	SenderPerDay int `json:"sender_per_day"` // per sender
	MaxText      int `json:"max_text_bytes"` // longer content goes in a handoff; the message carries its reference
	HoldHours    int `json:"hold_hours"`     // queued or held messages expire after this
	MaxBatch     int `json:"max_batch"`      // messages combined into one turn
	MaxAttempts  int `json:"max_attempts"`   // delivery errors before a message is refused
	RetainDays   int `json:"retain_days"`    // finished messages are pruned after this
	RefusedHours int `json:"refused_hours"`  // refused entries (kept without their text) are pruned after this
	TickMillis   int `json:"tick_millis"`    // how often waiting messages are retried
	RetryMillis  int `json:"retry_millis"`   // wait after a delivery error
	PeerPerHour  int `json:"peer_per_hour"`  // inbound from one peer host, all its seats together
	PeerPerDay   int `json:"peer_per_day"`
	ReplayHours  int `json:"replay_hours"` // replay window W: a key is never sent after W, and its record is kept W+1h
}

func (c Config) withDefaults() Config {
	d := func(v *int, def int) {
		if *v <= 0 {
			*v = def
		}
	}
	d(&c.HopLimit, 6)
	d(&c.DepthLimit, 16)
	d(&c.PairPerHour, 6)
	d(&c.SenderPerDay, 60)
	d(&c.MaxText, 4096)
	d(&c.HoldHours, 7*24)
	d(&c.MaxBatch, 10)
	d(&c.MaxAttempts, 20)
	d(&c.RetainDays, 30)
	d(&c.RefusedHours, 24)
	d(&c.TickMillis, 250)
	d(&c.RetryMillis, 5000)
	d(&c.PeerPerHour, 30)
	d(&c.PeerPerDay, 120)
	d(&c.ReplayHours, 24)
	return c
}

// LoadConfig reads a JSON config file; a missing file is the defaults.
func LoadConfig(path string) (Config, error) {
	var c Config
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return c.withDefaults(), nil
	}
	if err != nil {
		return c, err
	}
	if err := json.Unmarshal(b, &c); err != nil {
		return c, err
	}
	return c.withDefaults(), nil
}

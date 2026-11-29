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
	StatusHeld      = "held"      // concurrent recipient with no open session
	StatusRefused   = "refused"   // a guard said no; Reason says which
	StatusExpired   = "expired"   // held or queued too long; the owner sees it, agents never do
	StatusCancelled = "cancelled" // the owner cancelled it before delivery
	StatusUnknown   = "unknown"   // delivery attempts kept failing with an unknown outcome: it may have landed
)

// Refusal reasons.
const (
	ReasonHopLimit      = "hop_limit"
	ReasonRateLimited   = "rate_limited"
	ReasonNoContent     = "no_content"
	ReasonTooLong       = "too_long"
	ReasonUnknownSeat   = "unknown_seat"
	ReasonSelf          = "self"
	ReasonOffline       = "offline"
	ReasonNoSender      = "no_sender"
	ReasonUnknownReply  = "unknown_reply_to"
	ReasonDeliveryError = "delivery_failed"

	// Federation (seat@instance) refusals.
	ReasonUnknownPeer     = "unknown_peer"     // the instance is not in this host's peer list
	ReasonPeerNotAllowed  = "peer_not_allowed" // the peer refused this host's token: it does not list this host (or the token is wrong)
	ReasonPeerUnreachable = "peer_unreachable" // max_attempts connection failures; nothing reached the peer
	ReasonPeerRejected    = "peer_rejected"    // the peer answered the request as malformed
)

// Message is one entry in the durable log.
type Message struct {
	ID          string     `json:"id"`
	From        string     `json:"from"` // the verified caller; never taken from tool arguments
	FromDisplay string     `json:"from_display,omitempty"`
	To          string     `json:"to"`
	ToKind      string     `json:"to_kind,omitempty"`
	Text        string     `json:"text"`
	Ref         string     `json:"ref,omitempty"`
	ReplyTo     string     `json:"reply_to,omitempty"`
	Hop         int        `json:"hop"`
	Chain       string     `json:"chain"`
	Status      string     `json:"status"`
	Reason      string     `json:"reason,omitempty"`
	Created     time.Time  `json:"created_at"`
	Delivered   *time.Time `json:"delivered_at,omitempty"`
	RunID       string     `json:"run_id,omitempty"`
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
	FirstTry time.Time `json:"first_try,omitempty"`
}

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

// Directory resolves addresses. The host implements it over its seats.
type Directory interface {
	Seat(addr string) (SeatInfo, bool)
	Seats() []SeatInfo
	// State is the cheap per-seat state the router polls while messages wait: idle (a session
	// can take a turn now), busy, no_session or offline. It must not scan or touch the disk.
	State(addr string) string
}

// Batch is what a Deliverer delivers: one turn for one recipient.
type Batch struct {
	ID     string // idempotency key; stable across retries of the same batch
	To     string
	Text   string
	Meta   json.RawMessage // under 1 KiB
	MsgIDs []string
}

// Outcome results.
const (
	OutDelivered = "delivered"
	OutBusy      = "busy"
	OutNoSession = "no_session"
	OutRefused   = "refused"
)

// Outcome is a Deliverer's answer. A returned error means the outcome is unknown.
type Outcome struct {
	Result string
	RunID  string
	Reason string // for OutRefused
}

// Deliverer hands a batch to its recipient as one turn, never starting a session. A retry with
// the same Batch.ID must not deliver twice.
type Deliverer interface {
	Deliver(ctx context.Context, b Batch) (Outcome, error)
}

// Caller is the verified sender: the session's seat and the run it is in (for hop counting).
type Caller struct {
	Seat    string
	Display string
	Run     string
}

// Request is one send.
type Request struct {
	From    Caller
	To      string
	Text    string
	Ref     string
	ReplyTo string

	// Set only for a message from another host (Key non-empty). From.Seat is then
	// seat@instance, with the instance the host authenticated.
	Key    string // the sending host's idempotency key: a replay answers with that message's status
	Origin string // the sending host's id for the message
	Hop    int    // the hop carried on the wire; the larger of it and the local count applies
	Chain  string
}

// Result is what the sender sees.
type Result struct {
	ID     string `json:"id"`
	Status string `json:"status"`
	Reason string `json:"reason,omitempty"`
}

// Filter selects log entries for the owner.
type Filter struct {
	Seat   string // from or to
	Status string
	Since  time.Time
}

// Config holds the guard numbers (starting values, not measured). Zero fields take defaults.
type Config struct {
	HopLimit     int `json:"hop_limit"`      // refuse a send whose hop would reach this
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
	d(&c.HopLimit, 3)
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

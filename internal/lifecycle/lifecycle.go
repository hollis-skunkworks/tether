// Package lifecycle is Tether v2's one lifecycle event stream and pre-start hook point.
//
// The host (internal/host) calls a *Bus at fixed points in a session's life. Hook modules
// register on the Bus and never touch session code:
//
//   - S12 (per-launch Ops token holder): a PreStartHook that adds OPS_* env paths, and a
//     Subscriber that stops the holder on Exited, revokes on Closed, and restarts holders on
//     Reattached without revoking.
//   - S06 (system session close): a Subscriber that posts Exited/Closed/Checkpoint to Ops
//     session_close_system.
//
// Every method on a nil *Bus is a no-op, so a host without hooks pays nothing.
//
// Delivery contract for subscribers: events for one subscriber arrive in order, one at a time;
// a failed Handle is retried (default 4 tries with backoff); an event with the same Key is
// delivered to a subscriber at most once per host process. Across a host restart delivery is
// not replayed: a subscriber that needs durability owns it once it has accepted the event
// (Ops does for session_close_system).
package lifecycle

import (
	"context"
	"fmt"
	"log/slog"
	"regexp"
	"sync"
	"time"
)

// Kind names a lifecycle event.
type Kind string

const (
	// Opened: the session record exists (open call returned), before its agent first starts.
	Opened Kind = "session.opened"
	// Started: an agent incarnation is running. Every start or resume is a new Incarnation.
	Started Kind = "session.started"
	// Exited: the agent process of an incarnation ended (clean exit, crash, operator stop, kill).
	// Not emitted when the host detaches and leaves the agent running (see Detached).
	Exited Kind = "session.exited"
	// Closed: the session was closed (archived) by a launcher, the owner or the system.
	Closed Kind = "session.closed"
	// Detached: the host is going down and leaves this session's agent running under its shim.
	// Subscribers must not stop holders' credentials or close the session on it.
	Detached Kind = "session.detached"
	// Reattached: after a host restart the agent was still running and the host reattached.
	Reattached Kind = "session.reattached"
	// Checkpoint: a compaction or similar checkpoint; Ops treats it as a checkpoint, not a close.
	Checkpoint Kind = "session.checkpoint"
)

// Exit and close reasons (Event.Reason).
const (
	ReasonExit       = "exit"       // the agent process ended on its own
	ReasonCrash      = "crash"      // unexpected end, the host will restart it
	ReasonStop       = "stop"       // an operator or launcher stopped it
	ReasonKill       = "kill"       // signalled
	ReasonExpired    = "expired"    // a monitor decided the lease expired
	ReasonSupervisor = "supervisor" // a monitor decided the process is gone
	ReasonClosed     = "closed"     // Closed events
	ReasonCompaction = "compaction" // Checkpoint events
)

// Event is one lifecycle fact about one session incarnation.
type Event struct {
	Kind    Kind   `json:"kind"`
	Session string `json:"session"`
	Seat    string `json:"seat"`
	// LaunchID and Context come from the open call (empty for sessions opened without them).
	LaunchID string            `json:"launch_id,omitempty"`
	Context  map[string]string `json:"context,omitempty"`
	// Incarnation is the StartedAt of the agent run this event is about (zero before the first
	// start). It is how a consumer tells "this exit is covered by an earlier close" from "a
	// resumed session ended again".
	Incarnation time.Time `json:"incarnation,omitzero"`
	Reason      string    `json:"reason,omitempty"`
	// LastStatus is one line: state, last error, exit code or signal.
	LastStatus string `json:"last_status,omitempty"`
	ExitCode   *int   `json:"exit_code,omitempty"`
	Signal     string `json:"signal,omitempty"`
	// TranscriptRef is a restricted pointer (host, log path, native conversation id), never content.
	TranscriptRef string `json:"transcript_ref,omitempty"`
	// Actor is who caused a Closed or stop: a principal id, "system" or "owner".
	Actor string `json:"actor,omitempty"`
	// Principal is the host-verified principal that launched the session (the authenticated launch-API
	// caller recorded by the host at open), "" for an owner-opened session or one the host never
	// recorded a principal for. It is never taken from Context, the session name or the seat name.
	Principal string    `json:"principal,omitempty"`
	At        time.Time `json:"at"`
}

// Key identifies an event for once-each delivery.
func (e Event) Key() string {
	return fmt.Sprintf("%s|%s|%d|%s", e.Kind, e.Session, e.Incarnation.UnixNano(), e.Reason)
}

// PreStart is what a PreStartHook is told before an agent process is spawned.
type PreStart struct {
	Session  string
	Seat     string
	LaunchID string
	Context  map[string]string
	// Principal: see Event.Principal.
	Principal string
	// Resumed is true when the session already has a native session to resume.
	Resumed bool
	// Facts records an identifier about this start on the session (for example "token_jti", the
	// holder's first token id). The launch API returns the facts to the caller that opened the
	// session. Never put a credential here: identifiers only. May be nil.
	Facts func(key, value string)
}

// Fact records an identifier on the session; a nil Facts is ignored.
func (p PreStart) Fact(key, value string) {
	if p.Facts != nil {
		p.Facts(key, value)
	}
}

// PreStartHook runs before an agent starts and may add environment variables. It gets the
// context of the start with the bus's per-hook timeout (default 20s). A failure or timeout is
// logged and the start proceeds: a hook is never fatal to a launch.
type PreStartHook interface {
	PreStart(ctx context.Context, p PreStart) (env map[string]string, err error)
}

// PreStartFunc adapts a function to PreStartHook.
type PreStartFunc func(context.Context, PreStart) (map[string]string, error)

func (f PreStartFunc) PreStart(ctx context.Context, p PreStart) (map[string]string, error) {
	return f(ctx, p)
}

// Subscriber receives lifecycle events. Handle must be idempotent: it is retried on error.
type Subscriber interface {
	Handle(ctx context.Context, e Event) error
}

// SubscriberFunc adapts a function to Subscriber.
type SubscriberFunc func(context.Context, Event) error

func (f SubscriberFunc) Handle(ctx context.Context, e Event) error { return f(ctx, e) }

// Subject is what a Selector is given: only host-recorded facts about a session.
type Subject struct {
	Session   string
	Seat      string
	Principal string
	Consumer  string
}

// Selector decides whether a hook or subscriber applies to a session. A nil Selector selects every
// session (the dedicated-host behaviour). It must be cheap and safe for concurrent use.
type Selector func(Subject) bool

// Options tune a Bus. Zero values give the defaults.
type Options struct {
	Log           *slog.Logger
	Retries       int           // tries per event per subscriber (default 4)
	Backoff       time.Duration // first retry wait, doubled each retry (default 1s)
	PreStartLimit time.Duration // per-hook timeout (default 20s)
	Buffer        int           // queued events per subscriber (default 256)
	HandleTimeout time.Duration // per Handle call (default 30s)
}

var envName = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,63}$`)

type hook struct {
	name string
	h    PreStartHook
	sel  Selector
}

type sub struct {
	name  string
	s     Subscriber
	sel   Selector
	kinds map[Kind]bool
	ch    chan Event
	seen  map[string]bool
	order []string
}

// Bus fans lifecycle events out to subscribers and runs pre-start hooks.
type Bus struct {
	opt   Options
	mu    sync.Mutex
	hooks []hook
	subs  []*sub
	wg    sync.WaitGroup
	done  chan struct{}
	shut  bool
}

// New returns a Bus.
func New(opt Options) *Bus {
	if opt.Log == nil {
		opt.Log = slog.Default()
	}
	if opt.Retries <= 0 {
		opt.Retries = 4
	}
	if opt.Backoff <= 0 {
		opt.Backoff = time.Second
	}
	if opt.PreStartLimit <= 0 {
		opt.PreStartLimit = 20 * time.Second
	}
	if opt.Buffer <= 0 {
		opt.Buffer = 256
	}
	if opt.HandleTimeout <= 0 {
		opt.HandleTimeout = 30 * time.Second
	}
	return &Bus{opt: opt, done: make(chan struct{})}
}

// AddPreStart registers a hook. Hooks run in registration order; later hooks may not override
// an environment name an earlier hook set.
func (b *Bus) AddPreStart(name string, h PreStartHook) { b.AddPreStartFor(name, h, nil) }

// AddPreStartFor registers a hook that runs only for sessions the selector accepts.
func (b *Bus) AddPreStartFor(name string, h PreStartHook, sel Selector) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.hooks = append(b.hooks, hook{name, h, sel})
}

// Subscribe registers a subscriber for the given kinds (none: every kind).
func (b *Bus) Subscribe(name string, s Subscriber, kinds ...Kind) {
	b.SubscribeFor(name, s, nil, kinds...)
}

// SubscribeFor registers a subscriber that receives only events of sessions the selector accepts. The
// selector is evaluated at Emit, from the event's own recorded principal, so a delayed or replayed
// event is judged by what the host recorded, not by the state of a later caller.
func (b *Bus) SubscribeFor(name string, s Subscriber, sel Selector, kinds ...Kind) {
	if b == nil {
		return
	}
	sb := &sub{name: name, s: s, sel: sel, kinds: map[Kind]bool{}, ch: make(chan Event, b.opt.Buffer), seen: map[string]bool{}}
	for _, k := range kinds {
		sb.kinds[k] = true
	}
	b.mu.Lock()
	b.subs = append(b.subs, sb)
	b.mu.Unlock()
	b.wg.Add(1)
	go b.run(sb)
}

// PreStart runs the hooks and returns the merged environment additions. Invalid names and
// collisions are dropped with a log line; errors and timeouts are logged, never returned.
func (b *Bus) PreStart(ctx context.Context, p PreStart) map[string]string {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	hooks := append([]hook(nil), b.hooks...)
	b.mu.Unlock()
	env := map[string]string{}
	subj := Subject{Session: p.Session, Seat: p.Seat, Principal: p.Principal, Consumer: p.Context["consumer"]}
	for _, h := range hooks {
		if h.sel != nil && !h.sel(subj) {
			continue
		}
		hctx, cancel := context.WithTimeout(ctx, b.opt.PreStartLimit)
		add, err := h.h.PreStart(hctx, p)
		cancel()
		if err != nil {
			b.opt.Log.Warn("pre-start hook failed; the start proceeds", "hook", h.name, "session", p.Session, "err", err)
			continue
		}
		for k, v := range add {
			if !envName.MatchString(k) {
				b.opt.Log.Warn("pre-start hook env name refused", "hook", h.name, "name", k)
				continue
			}
			if _, taken := env[k]; taken {
				b.opt.Log.Warn("pre-start hook env name already set", "hook", h.name, "name", k)
				continue
			}
			env[k] = v
		}
	}
	return env
}

// Emit queues an event for every matching subscriber and returns at once. A full subscriber
// queue drops the event for that subscriber with a log line (a stuck subscriber must not stall
// the host).
func (b *Bus) Emit(e Event) {
	if b == nil {
		return
	}
	if e.At.IsZero() {
		e.At = time.Now().UTC()
	}
	b.mu.Lock()
	subs := append([]*sub(nil), b.subs...)
	shut := b.shut
	b.mu.Unlock()
	if shut {
		return
	}
	subj := Subject{Session: e.Session, Seat: e.Seat, Principal: e.Principal, Consumer: e.Context["consumer"]}
	for _, s := range subs {
		if len(s.kinds) > 0 && !s.kinds[e.Kind] {
			continue
		}
		if s.sel != nil && !s.sel(subj) {
			continue
		}
		select {
		case s.ch <- e:
		default:
			b.opt.Log.Error("lifecycle subscriber queue full; event dropped", "subscriber", s.name, "kind", e.Kind, "session", e.Session)
		}
	}
}

func (b *Bus) run(s *sub) {
	defer b.wg.Done()
	for {
		select {
		case e := <-s.ch:
			b.deliver(s, e)
		case <-b.done:
			for { // drain what is queued, then stop
				select {
				case e := <-s.ch:
					b.deliver(s, e)
				default:
					return
				}
			}
		}
	}
}

func (b *Bus) deliver(s *sub, e Event) {
	key := e.Key()
	if s.seen[key] {
		return
	}
	wait := b.opt.Backoff
	var err error
	for try := 1; try <= b.opt.Retries; try++ {
		ctx, cancel := context.WithTimeout(context.Background(), b.opt.HandleTimeout)
		err = s.s.Handle(ctx, e)
		cancel()
		if err == nil {
			s.seen[key] = true
			s.order = append(s.order, key)
			if len(s.order) > 4096 {
				delete(s.seen, s.order[0])
				s.order = s.order[1:]
			}
			return
		}
		if try == b.opt.Retries {
			break
		}
		select {
		case <-time.After(wait):
		case <-b.done:
			// shutting down: one last immediate try is all that is left
			wait = 0
		}
		wait *= 2
	}
	b.opt.Log.Error("lifecycle event not delivered", "subscriber", s.name, "kind", e.Kind, "session", e.Session, "err", err)
}

// Close stops accepting events, delivers what is queued and waits up to timeout.
func (b *Bus) Close(timeout time.Duration) {
	if b == nil {
		return
	}
	b.mu.Lock()
	if b.shut {
		b.mu.Unlock()
		return
	}
	b.shut = true
	b.mu.Unlock()
	close(b.done)
	fin := make(chan struct{})
	go func() { b.wg.Wait(); close(fin) }()
	select {
	case <-fin:
	case <-time.After(timeout):
		b.opt.Log.Warn("lifecycle bus closed with events undelivered")
	}
}

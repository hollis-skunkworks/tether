package host

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Consumer guard (tether.consumer_guard: off | log | enforce). Policy, not security: it keeps each
// consumer of a shared host (Tachyon, Ops, ...) to its own sessions by default, with a logged break
// glass for broad use. It adds no auth and no keys; a caller names itself in a header its own
// configuration plants (launch-mcp, Tachyon chat, Ops), and agents do not edit that config.
//
//   - Opens (launch route, seat-less launch, owner open, owner send that opens) stamp
//     context.consumer from the header. With neither the header nor context.consumer the open is
//     refused (consumer_required); a header and a context.consumer that differ are consumer_mismatch.
//   - Lists and events (/sessions, /events, /seats, /seats/{seat}/archived) are filtered to the
//     header's consumer. An explicit ?consumer= or ?context.consumer= that differs is consumer_mismatch.
//   - Reads, sends, controls and close of one session (by path or by send body) need the session's
//     context.consumer to equal the header's; an unstamped session is consumer_mismatch.
//   - Break glass: ?any_consumer=1 or X-Tether-Any-Consumer: 1 skips all of the above, and every use
//     is logged with the caller.
//
// log mode records what enforce would refuse (and still stamps opens) but refuses and filters
// nothing. filter mode is between the two: it refuses only an open that names no consumer at all,
// filters lists and events when the header names a consumer (no header: everything, logged), and
// only logs session reads, sends and controls; break glass returns everything even with a header. Internal callers (background opens, the mailbox, MCP tools) carry no guarded request and
// are not affected.

// Consumer guard modes.
const (
	ConsumerGuardOff     = "off"
	ConsumerGuardLog     = "log"
	ConsumerGuardFilter  = "filter"
	ConsumerGuardEnforce = "enforce"

	// ConsumerHeader names the calling consumer; AnyConsumerHeader "1" is the break glass.
	ConsumerHeader    = "X-Tether-Consumer"
	AnyConsumerHeader = "X-Tether-Any-Consumer"
)

var (
	// ErrConsumerRequired: a guarded call named no consumer.
	ErrConsumerRequired = errors.New("consumer_required")
	// ErrConsumerMismatch: the call's consumer is not the session's (or the session has none).
	ErrConsumerMismatch = errors.New("consumer_mismatch")

	consumerRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$`)
)

// ValidConsumerGuard reports whether mode is a known consumer_guard setting ("" is off).
func ValidConsumerGuard(mode string) bool {
	switch mode {
	case "", ConsumerGuardOff, ConsumerGuardLog, ConsumerGuardFilter, ConsumerGuardEnforce:
		return true
	}
	return false
}

// ValidConsumer reports whether v is a consumer name the guard accepts.
func ValidConsumer(v string) bool { return consumerRE.MatchString(v) }

// consumerCall is the guard's view of one HTTP request, carried on its context.
type consumerCall struct {
	mode     string
	consumer string // from the header, else consumer_by_principal; "" when neither
	// byPrincipal: consumer came from consumer_by_principal, not the header.
	byPrincipal bool
	any         bool
	surface     string
	method      string
	path        string
	principal   string
	peer        string
}

// source is where the call's consumer came from: header, principal (consumer_by_principal) or none.
func (c *consumerCall) source() string {
	switch {
	case c.consumer == "":
		return "none"
	case c.byPrincipal:
		return "principal"
	}
	return "header"
}

type consumerCallKey struct{}

func consumerCallOf(ctx context.Context) *consumerCall {
	c, _ := ctx.Value(consumerCallKey{}).(*consumerCall)
	return c
}

// guardStats are the guard's counters, reported by GET /health.
type guardStats struct {
	wouldRefuse, refused, breakGlass, stamped atomic.Int64
	mu                                        sync.Mutex
	lastLog                                   map[string]time.Time
}

func (h *Host) consumerGuardMode() string {
	if m := h.cfg.ConsumerGuard; m != "" {
		return m
	}
	return ConsumerGuardOff
}

// ConsumerGuardHealth is the guard's mode and counters since start.
func (h *Host) ConsumerGuardHealth() map[string]any {
	return map[string]any{"mode": h.consumerGuardMode(), "would_refuse": h.guard.wouldRefuse.Load(), "refused": h.guard.refused.Load(),
		"break_glass": h.guard.breakGlass.Load(), "stamped": h.guard.stamped.Load()}
}

// ConsumerGuard wraps one surface's handler (paths relative to the surface: /sessions/{id}, /chat/v1/...).
func (h *Host) ConsumerGuard(surface string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mode := h.consumerGuardMode()
		if mode == ConsumerGuardOff {
			next.ServeHTTP(w, r)
			return
		}
		c := &consumerCall{mode: mode, surface: surface, method: r.Method, path: r.URL.Path, principal: principalID(r), peer: r.RemoteAddr,
			any: r.URL.Query().Get("any_consumer") == "1" || r.Header.Get(AnyConsumerHeader) == "1"}
		if v := strings.TrimSpace(r.Header.Get(ConsumerHeader)); consumerRE.MatchString(v) {
			c.consumer = v
		} else if v, ok := h.cfg.ConsumerByPrincipal[c.principal]; ok {
			// No header: the caller's authenticated principal names its consumer (server-side stamping
			// for a client that cannot send the header). An explicit header always wins.
			c.consumer, c.byPrincipal = v, true
		}
		if c.any {
			h.guard.breakGlass.Add(1)
			h.log.Info("consumer_guard break_glass", "surface", surface, "consumer", c.consumer, "consumer_source", c.source(), "principal", c.principal, "peer", c.peer,
				"method", r.Method, "path", r.URL.Path)
			next.ServeHTTP(w, r)
			return
		}
		r = r.WithContext(context.WithValue(r.Context(), consumerCallKey{}, c))
		if r.Method == http.MethodGet && isListPath(r.URL.Path) {
			q := r.URL.Query()
			asked := q.Get("consumer")
			if asked == "" {
				asked = q.Get("context.consumer")
			}
			var err error
			switch {
			case c.consumer == "" && asked == "":
				err = fmt.Errorf("%w: name the consumer in the %s header (or pass ?any_consumer=1)", ErrConsumerRequired, ConsumerHeader)
			case c.consumer != "" && asked != "" && asked != c.consumer:
				err = fmt.Errorf("%w: header consumer %q, query consumer %q", ErrConsumerMismatch, c.consumer, asked)
			}
			if err != nil && h.guardRefuse(c, "", err, false) {
				writeGuardErr(w, err)
				return
			}
		} else if id, ok := h.sessionOfPath(r.URL.Path); ok && id != "" {
			if err := h.guardSession(r.Context(), id); err != nil {
				writeGuardErr(w, err)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// isListPath: the guard filters these listings to the caller's consumer.
func isListPath(p string) bool {
	switch {
	case p == "/sessions", p == "/events", p == "/seats":
		return true
	case strings.HasPrefix(p, "/seats/") && strings.HasSuffix(p, "/archived"):
		return true
	}
	return false
}

// guardRefuse records a decision the guard would refuse and reports whether to refuse it now (enforce).
//
// refuseInFilter: filter mode refuses this one too (an open that names no consumer).
func (h *Host) guardRefuse(c *consumerCall, session string, err error, refuseInFilter bool) bool {
	enforce := c.mode == ConsumerGuardEnforce || (c.mode == ConsumerGuardFilter && refuseInFilter)
	decision := "would_refuse"
	if enforce {
		decision = "refused"
		h.guard.refused.Add(1)
	} else {
		h.guard.wouldRefuse.Add(1)
	}
	// Pollers repeat the same call every few seconds: log each distinct one at most once a minute.
	code := strings.SplitN(err.Error(), ":", 2)[0]
	peerHost := c.peer
	if host, _, err := net.SplitHostPort(c.peer); err == nil {
		peerHost = host // each connection has a new port
	}
	key := strings.Join([]string{c.surface, peerHost, c.principal, c.consumer, c.method, pathClass(c.path), code}, "\x00")
	h.guard.mu.Lock()
	if h.guard.lastLog == nil {
		h.guard.lastLog = map[string]time.Time{}
	}
	now := time.Now()
	logIt := now.Sub(h.guard.lastLog[key]) >= time.Minute
	if logIt {
		h.guard.lastLog[key] = now
		if len(h.guard.lastLog) > 4096 {
			clear(h.guard.lastLog)
		}
	}
	h.guard.mu.Unlock()
	if logIt {
		h.log.Info("consumer_guard "+decision, "code", code, "surface", c.surface, "consumer", c.consumer, "consumer_source", c.source(), "principal", c.principal,
			"peer", c.peer, "method", c.method, "path", c.path, "session", session, "detail", err.Error())
	}
	return enforce
}

// pathClass folds ids out of a path for log de-duplication.
func pathClass(p string) string {
	parts := strings.Split(p, "/")
	if len(parts) > 2 && (parts[1] == "sessions" || parts[1] == "seats") {
		parts[2] = "*"
	}
	return strings.Join(parts, "/")
}

func writeGuardErr(w http.ResponseWriter, err error) {
	code, status := guardErrCode(err)
	writeJSON(w, status, map[string]any{"result": "refused", "code": code, "message": err.Error()})
}

func guardErrCode(err error) (string, int) {
	if errors.Is(err, ErrConsumerRequired) {
		return "consumer_required", http.StatusBadRequest
	}
	return "consumer_mismatch", http.StatusForbidden
}

// guardSession checks a guarded call against one session's consumer. Nil when the call is not
// guarded, is break glass, the session is unknown here (the handler answers), it matches, or the
// guard only logs.
func (h *Host) guardSession(ctx context.Context, id string) error {
	c := consumerCallOf(ctx)
	if c == nil {
		return nil
	}
	s := h.session(id)
	if s == nil {
		return nil
	}
	have := s.record().LaunchContext["consumer"]
	var err error
	switch {
	case c.consumer == "":
		err = fmt.Errorf("%w: name the consumer in the %s header (or pass ?any_consumer=1)", ErrConsumerRequired, ConsumerHeader)
	case have == "":
		err = fmt.Errorf("%w: session %s carries no consumer (pass ?any_consumer=1 to reach it)", ErrConsumerMismatch, id)
	case have != c.consumer:
		err = fmt.Errorf("%w: session %s belongs to consumer %q", ErrConsumerMismatch, id, have)
	}
	if err != nil && h.guardRefuse(c, id, err, false) {
		return err
	}
	return nil
}

// guardOpen stamps a guarded open's context with the caller's consumer, or refuses the open. It
// returns the context to record (a copy when stamped).
func (h *Host) guardOpen(ctx context.Context, in map[string]string) (map[string]string, error) {
	c := consumerCallOf(ctx)
	if c == nil {
		return in, nil
	}
	have := in["consumer"]
	var err error
	switch {
	case c.consumer == "" && have == "":
		err = fmt.Errorf("%w: name the consumer in the %s header or context.consumer", ErrConsumerRequired, ConsumerHeader)
	case c.consumer != "" && have != "" && have != c.consumer:
		err = fmt.Errorf("%w: header consumer %q, context.consumer %q", ErrConsumerMismatch, c.consumer, have)
	case c.consumer != "" && have == "":
		if len(in) >= MaxContextEntries {
			err = fmt.Errorf("%w: no room to stamp context.consumer (at most %d context entries)", ErrInvalid, MaxContextEntries)
			return in, err
		}
		out := cloneContext(in)
		if out == nil {
			out = map[string]string{}
		}
		out["consumer"] = c.consumer
		h.guard.stamped.Add(1)
		return out, nil
	}
	if err != nil && h.guardRefuse(c, "", err, errors.Is(err, ErrConsumerRequired)) {
		return in, err
	}
	return in, nil
}

// guardFilter is the consumer a guarded listing is narrowed to ("" : no narrowing): enforce and filter.
func guardFilter(ctx context.Context) string {
	if c := consumerCallOf(ctx); c != nil && (c.mode == ConsumerGuardEnforce || c.mode == ConsumerGuardFilter) {
		return c.consumer
	}
	return ""
}

// guardPicks reports whether an owner send with no session may pick session rec (in enforce only,
// the caller's consumer's sessions are candidates; filter mode never changes which session a send reaches).
func guardPicks(ctx context.Context, launchContext map[string]string) bool {
	c := consumerCallOf(ctx)
	if c == nil || c.mode != ConsumerGuardEnforce || c.consumer == "" {
		return true
	}
	return launchContext["consumer"] == c.consumer
}

// sessionByConversation is the session whose chat conversation id is conv, or "".
func (h *Host) sessionByConversation(conv string) string {
	if conv == "" {
		return ""
	}
	h.mu.Lock()
	all := make(map[string]*session, len(h.sessions))
	for id, s := range h.sessions {
		all[id] = s
	}
	h.mu.Unlock()
	for id, s := range all { // record() takes the session's own lock: never under h.mu
		if s.record().ConversationID == conv {
			return id
		}
	}
	return ""
}

// sessionOfPath is the session a request path addresses, if any: /sessions/{id}[/...],
// /chat/v1/agents/{session}/conversation[/...] and /chat/v1/conversations/{conversation}[/...].
func (h *Host) sessionOfPath(path string) (string, bool) {
	seg := func(rest string) string {
		id, _, _ := strings.Cut(rest, "/")
		return id
	}
	switch {
	case strings.HasPrefix(path, "/sessions/"):
		if id := seg(strings.TrimPrefix(path, "/sessions/")); id != "" {
			return id, true
		}
	case strings.HasPrefix(path, "/chat/v1/agents/"):
		if id := seg(strings.TrimPrefix(path, "/chat/v1/agents/")); id != "" {
			return id, true
		}
	case strings.HasPrefix(path, "/chat/v1/conversations/"):
		if conv := seg(strings.TrimPrefix(path, "/chat/v1/conversations/")); conv != "" {
			return h.sessionByConversation(conv), true
		}
	}
	return "", false
}

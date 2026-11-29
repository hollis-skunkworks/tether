package messaging

import (
	"context"
	"strings"
	"time"
)

// Session routing. A seat can have several open sessions (a concurrent seat), each its own
// workstream. A message is for one of them, and only that one ever takes it as a turn:
//
//   - the session the sender names (Request.Session);
//   - for a reply (reply_to), the session that sent the original, on this host (durable
//     correlation through the log, so it holds across restarts and across hosts: each host
//     resolves reply_to in its own log);
//   - otherwise the seat's only open session, if it is already assigned (Directory.Resolve).
//
// Anything else is held with a reason: no_open_session and session_unassigned resolve by
// themselves once the seat has one open, assigned session; ambiguous_session stays held until the
// owner routes it (Route) or cancels it, or it expires. A session that is busy queues its messages;
// one that is paused, crashed, archived or gone holds them. None of these ever redirects a
// message to a sibling.

// routeLocked binds a new message to its session, or holds it, and returns the sender's answer.
// inst is the recipient's instance when it is on another host. Callers hold r.mu.
func (r *Router) routeLocked(m *Message, req Request, orig *Message, inst string) Result {
	want := strings.TrimSpace(req.Session)
	if inst != "" {
		// A session on the peer is the peer's to check: it travels in the envelope (to_session)
		// and the peer delivers there or nowhere. A reply needs none: the peer resolves reply_to
		// in its own log.
		if want != "" {
			m.ToSession, m.Route = want, RouteExplicit
		}
		return Result{ID: m.ID, Status: StatusQueued, Session: m.ToSession}
	}
	route := RouteExplicit
	if orig != nil && orig.From == m.To && orig.FromSession != "" {
		if want != "" && want != orig.FromSession {
			return refuseWith(m, ReasonSessionMismatch, "reply_to "+orig.ID+" goes back to session "+orig.FromSession+"; leave session out or name that one")
		}
		want, route = orig.FromSession, RouteReply
	}
	if want != "" {
		switch st := r.dir.Target(m.To, want); st {
		case ReasonUnknownSession, ReasonSessionClosed:
			return refuseWith(m, st, heldDetail(st, m.To, want))
		}
		m.ToSession, m.Route = want, route
		return Result{ID: m.ID, Status: StatusQueued, Session: want}
	}
	r.bindLocked(m, m.To)
	return Result{ID: m.ID, Status: m.Status, Reason: m.Reason, Session: m.ToSession, Detail: m.Detail}
}

// bindLocked binds a seat-only message to the seat's only open, assigned session, or holds it
// with the reason it cannot be. It reports whether m changed.
func (r *Router) bindLocked(m *Message, to string) bool {
	sess, reason := r.dir.Resolve(to)
	if sess != "" {
		m.ToSession, m.Route = sess, RouteSole
		setWaitingLocked([]*Message{m}, StatusQueued, "", "")
		return true
	}
	st := StatusHeld
	if reason == ReasonNoOpenSession && m.ToKind == KindContinuity {
		st = StatusQueued // a continuity seat's one session will be opened
	}
	return setWaitingLocked([]*Message{m}, st, reason, heldDetail(reason, to, ""))
}

// routeWaitingLocked tries to bind the recipient's waiting messages that have no session yet. An
// ambiguous one stays held (the owner routes it): a seat that later has one session left must
// not receive what was sent while it had several. It reports whether anything changed.
func (r *Router) routeWaitingLocked(to string) bool {
	changed := false
	for _, m := range r.msgs {
		if m.To != to || !waiting(m) || m.ToSession != "" || m.Reason == ReasonAmbiguous {
			continue
		}
		if r.bindLocked(m, to) {
			changed = true
		}
	}
	return changed
}

// setWaitingLocked sets status, reason and detail on waiting messages; it reports whether any
// changed (and so whether the log needs writing).
func setWaitingLocked(ms []*Message, status, reason, detail string) bool {
	changed := false
	for _, m := range ms {
		if m.Status != status || m.Reason != reason || m.Detail != detail {
			m.Status, m.Reason, m.Detail, changed = status, reason, detail, true
		}
	}
	return changed
}

// heldDetail is the actionable text for a held or refused routing reason.
func heldDetail(reason, seat, sess string) string {
	switch reason {
	case ReasonNoOpenSession:
		return "seat " + seat + " has no open session; the message waits until one is opened and assigned"
	case ReasonUnassigned:
		if sess == "" {
			return "seat " + seat + "'s only open session has not been given its work yet; the message waits until its owner starts it"
		}
		return "session " + sess + " has not been given its work yet; the message waits until its owner starts it"
	case ReasonAmbiguous:
		return "seat " + seat + " has more than one open session: send again with session set to one of them (list_seats), or answer with reply_to; the owner can route or cancel this one"
	case ReasonSessionPaused:
		return "the owner stopped session " + sess + "; the message waits until it is started again"
	case ReasonSessionCrashed:
		return "session " + sess + "'s agent is not running; the message waits until it is"
	case ReasonSessionClosed:
		return "session " + sess + " is archived; the owner can restore it or route the message"
	case ReasonUnknownSession:
		return "seat " + seat + " has no session " + sess + " (list_seats shows its sessions)"
	}
	return ""
}

// Route binds a waiting message to one session of its recipient seat: the owner's way to settle
// an ambiguous seat-only message, or to move one off a session that went away. The session must
// exist and not be archived; it is then delivered like any targeted message (and stays held if
// that session is not assigned or is paused).
func (r *Router) Route(ctx context.Context, id, session string) (Result, error) {
	session = strings.TrimSpace(session)
	r.mu.Lock()
	m := r.byIDLocked(id)
	if m == nil {
		r.mu.Unlock()
		return Result{}, ErrNotFound
	}
	if !waiting(m) || r.remoteInstance(m.To) != "" || session == "" || (m.Batch != "" && m.ToSession != "") {
		r.mu.Unlock()
		return Result{}, ErrNotRoutable
	}
	switch st := r.dir.Target(m.To, session); st {
	case ReasonUnknownSession, ReasonSessionClosed:
		r.mu.Unlock()
		return Result{}, &SessionError{Reason: st}
	}
	m.ToSession, m.Route = session, RouteOwner
	m.Status, m.Reason, m.Detail, m.NextTry = StatusQueued, "", "", time.Time{}
	if err := r.saveLocked(); err != nil {
		r.log.Error("messages: save", "err", err)
	}
	to := m.To
	r.mu.Unlock()
	r.deliverTarget(ctx, to)
	r.mu.Lock()
	defer r.mu.Unlock()
	return Result{ID: m.ID, Status: m.Status, Reason: m.Reason, Session: m.ToSession, Detail: m.Detail}, nil
}

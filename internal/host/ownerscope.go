package host

import (
	"context"
	"net/http"
	"strings"

	chat "github.com/hollis-labs/libs/agent/chat"
)

// Owner and chat scope (T2). The tether.session surfaces (owner routes /sessions/{id}/..., /chat/v1, the
// approvals queue and the tether_session_* MCP tools) follow the same ownership as the launch API: a
// verified principal reads or controls a session it owns (ownerOf: the launch ledger's owner, else the
// verified opener recorded as opened_by) or one whose owner granted it (tether.launch_grants). Before
// this, any tether.session key reached every session on the host, so on a shared engine one consumer's
// chat key could read and steer another consumer's sessions.
//
// Compatibility, by design:
//   - A session with no owner (a background open, a record from before opened_by, an owner open with no
//     verified guard) stays reachable by every tether.session key, as before: it was never bound to a
//     consumer, and the host's own owner tooling opens sessions that way.
//   - A caller with no verified principal (auth off or permissive) is the single host owner: grants and
//     bindings refuse to start outside enforce mode, so isolation is never claimed there.
//   - tether.owner_principals names verified principals with full owner access (the host's operator).

// AllowSession reports whether the caller authenticated on ctx may read (control false) or control
// (control true) the session through the owner, chat and MCP surfaces.
func (h *Host) AllowSession(ctx context.Context, session string, control bool) bool {
	h.mu.Lock()
	f := h.ownerAccess
	h.mu.Unlock()
	if f == nil {
		return true
	}
	return f(VerifiedPrincipal(ctx), session, control)
}

// setOwnerAccess installs the decision (the Launcher holds the ledger and the grants).
func (h *Host) setOwnerAccess(f func(me, session string, control bool) bool) {
	h.mu.Lock()
	h.ownerAccess = f
	h.mu.Unlock()
}

// ownerScopeCan is the owner-surface rule; see the package comment above.
func (l *Launcher) ownerScopeCan(me, session string, control bool) bool {
	if !ValidPrincipal(me) {
		return true
	}
	for _, p := range l.h.cfg.OwnerPrincipals {
		if p == me {
			return true
		}
	}
	owner, ok := l.ownerOf(session)
	if !ok {
		return true
	}
	return l.canOwner(me, owner, control)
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

// sessionOfPath is the session a request path addresses on the owner and chat surfaces, if any:
// /sessions/{id}[/...], /chat/v1/agents/{session}/conversation[/...] and
// /chat/v1/conversations/{conversation}[/...] (mapped to its session).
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

// ownerScope gates the owner and chat routes by session. A session the caller may not reach answers
// 404 not_found, like one that does not exist, so ids are not probed across consumers. GET and HEAD
// need read; every other method needs control.
func (h *Host) ownerScope(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if id, ok := h.sessionOfPath(r.URL.Path); ok && id != "" {
			control := r.Method != http.MethodGet && r.Method != http.MethodHead
			if !h.AllowSession(r.Context(), id, control) {
				writeErr(w, chat.ErrNotFound)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

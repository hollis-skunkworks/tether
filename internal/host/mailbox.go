package host

import (
	"context"
	"path/filepath"
	"strings"
	"time"

	"github.com/hollis-skunkworks/tether/internal/mailbox"
	"github.com/hollis-skunkworks/tether/internal/seats"
)

// The runtime side of a launched session's Messaging (CW-20261218-0056/0057): the mailbox pump's wake
// target, and the readiness matrix the launch API returns.

// MailTarget is the exact-session wake target for internal/mailbox.
func (h *Host) MailTarget() mailbox.Target { return mailTarget{h} }

type mailTarget struct{ h *Host }

// State maps a session to what the pump may do now. A stopped session's queue is paused (a stop pauses
// it), so mail holds there until an operator or Ops wakes the session: mail never restarts a session
// someone stopped.
func (t mailTarget) State(id string) mailbox.TargetState {
	st, err := t.h.Status(id)
	switch {
	case err != nil, st.Archived, st.CloseRequested != nil:
		return mailbox.Gone
	case st.HoldStart, st.QueuePaused, st.MaintenanceQueuePaused:
		return mailbox.Paused
	case st.ActiveRun != "", st.State == StateStarting, st.State == StateRunning, st.State == StateWaiting, st.State == StateStalled:
		return mailbox.Busy
	case st.State == StateStopped, st.State == StateCrashed:
		return mailbox.Paused
	}
	return mailbox.Idle
}

// Wake queues one ordinary turn on exactly this session, keyed by requestID (a retry is a no-op).
func (t mailTarget) Wake(ctx context.Context, id, text, requestID string) error {
	_, err := t.h.SendMode(ctx, id, text, requestID, "queue")
	return err
}

// LiveSessions are the sessions that are not archived (the mailbox resumes their pumps after a host
// restart, when reattach events were emitted before it subscribed).
func (h *Host) LiveSessions() []Status {
	h.mu.Lock()
	ss := make([]*session, 0, len(h.sessions))
	for _, s := range h.sessions {
		ss = append(ss, s)
	}
	h.mu.Unlock()
	var out []Status
	for _, s := range ss {
		if st := s.status(); !st.Archived {
			out = append(out, st)
		}
	}
	return out
}

// MaxContextEntries bounds a launch's context. Ops's onboarding launch sends up to seven keys
// (workstream_id, job, correlation_id at start plus parent_correlation_id, requesting_task, boot_ref,
// guide_ref) and the runtime contract adds discussion, instance_handle and capabilities
// (CW-20261218-0053 #32224), so eight was too few.
const MaxContextEntries = 16

// Capability is one row of the readiness matrix. OK is nil when Tether does not own the probe (Owner
// names who proves it); otherwise it is the result of a real call, never of presence.
type Capability struct {
	OK        *bool     `json:"ok"`
	Reason    string    `json:"reason,omitempty"`
	Evidence  string    `json:"evidence,omitempty"`
	CheckedAt time.Time `json:"checked_at,omitzero"`
	Owner     string    `json:"owner"`
}

// Capabilities in the matrix, in order.
var readinessCaps = []string{"read", "post", "inbox", "receipt", "reply", "wake"}

// ReadinessSource adds runtime probes for a session (the mailbox module).
type ReadinessSource interface {
	Readiness(id string) map[string]Capability
}

// addressSource is an optional ReadinessSource extension: the session's verified Messaging address.
type addressSource interface {
	MessagingAddress(id string) string
}

// mailboxSource is an optional ReadinessSource extension: the session's pickup state (cursor, pending
// ids), readable after close so a replacement's binding can account for pending requests.
type mailboxSource interface {
	MailboxState(id string) map[string]any
}

// SetReadinessSource installs the runtime probes.
func (h *Host) SetReadinessSource(rs ReadinessSource) {
	h.readinessMu.Lock()
	h.readiness = rs
	h.readinessMu.Unlock()
}

// Readiness is the session's capability matrix. runtime_ready is true when every capability Tether
// owns that the launch asked for (context "capabilities"; all of them when absent) is proven; read
// and post belong to Ops (its assignment_get against the session's own token), so Ops joins them.
func (h *Host) Readiness(id string) (map[string]any, error) {
	st, err := h.Status(id)
	if err != nil {
		return nil, err
	}
	h.readinessMu.Lock()
	rs := h.readiness
	h.readinessMu.Unlock()
	rows := map[string]Capability{}
	if rs != nil {
		for k, v := range rs.Readiness(id) {
			rows[k] = v
		}
	}
	jti := st.LaunchFacts["token_jti"]
	for _, c := range []string{"read", "post"} {
		if _, ok := rows[c]; !ok {
			ev := "no ops token issued"
			if jti != "" {
				ev = "session ops token " + jti + " issued; Ops proves " + c + " with it"
			}
			rows[c] = Capability{Owner: "ops", Reason: "proven by Ops (assignment_get, status_post)", Evidence: ev}
		}
	}
	for _, c := range readinessCaps {
		if _, ok := rows[c]; !ok {
			rows[c] = Capability{OK: boolp(false), Owner: "tether", Reason: "messaging_not_configured"}
		}
	}
	want := readinessCaps
	if v := strings.TrimSpace(st.LaunchContext["capabilities"]); v != "" {
		want = nil
		for _, c := range strings.Split(v, ",") {
			if c = strings.TrimSpace(c); c != "" {
				want = append(want, c)
			}
		}
	}
	ready, missing := true, []string{}
	for _, c := range want {
		row, ok := rows[c]
		switch {
		case !ok:
			ready = false
			missing = append(missing, c+": unknown capability")
		case row.Owner != "tether":
		case row.OK == nil || !*row.OK:
			ready = false
			missing = append(missing, c+": "+row.Reason)
		}
	}
	out := map[string]any{"session": id, "seat": st.Seat, "instance_handle": st.LaunchContext["instance_handle"],
		"discussion": st.LaunchContext["discussion"], "runtime_ready": ready, "missing": missing, "requested": want, "capabilities": rows}
	if as, ok := rs.(addressSource); ok {
		if a := as.MessagingAddress(id); a != "" {
			out["messaging_address"] = a
		}
	}
	if ms, ok := rs.(mailboxSource); ok {
		if v := ms.MailboxState(id); v != nil {
			out["mailbox"] = v
		}
	}
	return out, nil
}

func boolp(b bool) *bool { return &b }

// SessionMCPNames are the server names in the host's session_mcp set (nil when none is configured).
// The readiness matrix uses them to say which agent tool path a capability goes through.
func (h *Host) SessionMCPNames() []string {
	if h.cfg.SessionMCP == "" {
		return nil
	}
	var set seats.Seat
	set.Dir, set.MCPConfig = filepath.Dir(h.cfg.SessionMCP), filepath.Base(h.cfg.SessionMCP)
	srvs, err := set.MCPServers()
	if err != nil {
		return nil
	}
	out := make([]string, 0, len(srvs))
	for _, s := range srvs {
		out = append(out, s.Name)
	}
	return out
}

package host

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"

	"github.com/hollis-skunkworks/seat-host/internal/messaging"
	"github.com/hollis-skunkworks/seat-host/internal/seats"
)

// Session routing, the host's side. A peer message is for one session (internal/messaging
// routing.go chooses which); the host answers the router's two questions about sessions
// (Directory.Target and Resolve) and delivers a batch to that session and no other.
//
// Admission: a session of a concurrent seat takes peer turns only once it is assigned, and it is
// assigned only by input that is not a peer message: the owner's own first turn in its chat, or
// a send through the host API (POST /seats/{seat}/send: the owner, or a parent seat starting it
// with a brief, both with the host token). Opening, renaming, restarting or resetting a session
// never assigns it, and the presence of waiting messages never does. A continuity seat's one
// session is the seat's only workstream and is always admitted.

// Assignment records how and when a session was given its work (Record.Assigned), or that it
// was checked and had none (Record.Unassigned). Either is final: a session's history is scanned
// at most once, when a host first loads a session from before session routing.
type Assignment struct {
	At      time.Time `json:"at"`
	By      string    `json:"by"`                // AssignedBy* (Assigned) | UnassignedBy* (Unassigned)
	Run     string    `json:"run,omitempty"`     // the run of the turn that assigned it
	Message string    `json:"message,omitempty"` // for By history: the user message in the chat log
}

// How a session was assigned.
const (
	AssignedByOwner    = "owner_input" // the owner's own turn in the session's chat
	AssignedByHostSend = "host_send"   // a send through the host API (owner, or a parent with a brief)
	AssignedByHistory  = "history"     // a session from before session routing with an owner turn in its log
)

// Why a session is marked unassigned.
const (
	UnassignedByCreated = "created" // opened by this version, not yet given its work
	UnassignedByReset   = "reset"   // its conversation was reset
	UnassignedByHistory = "history" // from before session routing, and its log has no owner turn
)

// ownerTurn: a user turn with this meta is the owner's (or a host-API send), not a peer batch
// (kind "peer") or one of the host's own automatic turns (auto: a peer label, a late card answer,
// a restart continuation). It is what assigns a session.
func ownerTurn(meta map[string]json.RawMessage) bool {
	var kind string
	_ = json.Unmarshal(meta["kind"], &kind)
	if kind == "peer" {
		return false
	}
	switch a := strings.TrimSpace(string(meta["auto"])); a {
	case "", "null", "false", `""`:
		return true
	}
	return false
}

// assignedBy says whether a turn assigns the session it starts in, and how: "" for a peer
// message and for the host's own automatic turns, which never do.
func assignedBy(meta json.RawMessage) string {
	m := map[string]json.RawMessage{}
	if len(meta) > 0 && json.Unmarshal(meta, &m) != nil {
		return AssignedByOwner // not ours to read: it came through the owner's chat
	}
	if !ownerTurn(m) {
		return ""
	}
	if string(m["forwarded"]) == "true" {
		return AssignedByHostSend
	}
	return AssignedByOwner
}

// migrateAssignments gives each session that has neither an Assigned nor an Unassigned record
// (one from before session routing) its record, once, from its chat log: assigned (by history,
// with the run and message) if the log has at least one owner turn (ownerTurn), else unassigned.
// It runs before the router's first tick. A log that cannot be read is left for the next start.
func (h *Host) migrateAssignments(ctx context.Context) {
	h.mu.Lock()
	var ss []*session
	for _, s := range h.sessions {
		if r := s.record(); r.Assigned == nil && r.Unassigned == nil {
			ss = append(ss, s)
		}
	}
	h.mu.Unlock()
	if len(ss) == 0 {
		return
	}
	sortSessions(ss)
	for _, s := range ss {
		rec := s.record()
		found, run, msg, err := h.firstOwnerTurn(ctx, rec.ConversationID)
		if err != nil {
			h.log.Warn("session routing: could not read the log to assign a session; it stays unassigned for now", "session", rec.ID, "err", err)
			continue
		}
		now := time.Now().UTC()
		s.mu.Lock()
		if found {
			s.rec.Assigned = &Assignment{At: now, By: AssignedByHistory, Run: run, Message: msg}
		} else {
			s.rec.Unassigned = &Assignment{At: now, By: UnassignedByHistory}
		}
		s.mu.Unlock()
		h.log.Info("session routing: assignment from history", "session", rec.ID, "assigned", found, "run", run)
	}
	_ = h.persist()
}

// firstOwnerTurn scans a conversation's log, newest window first, for its earliest owner turn.
func (h *Host) firstOwnerTurn(ctx context.Context, conv string) (found bool, run, msg string, err error) {
	if conv == "" {
		return false, "", "", nil
	}
	var before uint64
	for {
		hist, err := h.svc.History(ctx, conv, chat.HistoryOptions{Before: before, Runs: chat.MaxHistoryRuns})
		if err != nil {
			return false, "", "", err
		}
		for _, ev := range hist.Events {
			if string(ev.Verb) == "message.start" && ev.Role == "user" && ownerTurn(ev.Meta) {
				found, run, msg = true, ev.RunID, ev.MessageID
				break // the earliest in this window; an older window may hold an earlier one
			}
		}
		if !hist.More || hist.From == 0 || (before != 0 && hist.From >= before) {
			return found, run, msg, nil
		}
		before = hist.From
	}
}

// admitted: the session may take peer turns (when it is free).
func (h *Host) admitted(rec Record) bool {
	return rec.Assigned != nil || h.cachedShape(rec.Seat) == seats.Continuity
}

// cachedShape is the seat's shape as of the last scan (no disk access): "" if never seen.
func (h *Host) cachedShape(seat string) string {
	h.shapesMu.Lock()
	defer h.shapesMu.Unlock()
	return h.shapes[seat]
}

// targetState is Directory.Target for one session: idle, busy, or why it is held.
func (h *Host) targetState(s *session, seat string) string {
	rec := s.record()
	switch {
	case rec.Seat != seat:
		return messaging.ReasonUnknownSession
	case rec.Archived:
		return messaging.ReasonSessionClosed
	case !h.admitted(rec):
		return messaging.ReasonUnassigned
	case rec.QueuePaused || rec.MaintenanceHold:
		return messaging.ReasonSessionPaused
	}
	st := s.status()
	switch {
	case st.State == StateCrashed:
		return messaging.ReasonSessionCrashed
	case sessionIdle(st):
		return messaging.TargetIdle
	}
	return messaging.TargetBusy
}

// liveSessions are a seat's open (not archived) sessions, oldest first. In memory only.
func (h *Host) liveSessions(seat string) []*session {
	h.mu.Lock()
	var out []*session
	for _, s := range h.sessions {
		if r := s.record(); r.Seat == seat && !r.Archived {
			out = append(out, s)
		}
	}
	h.mu.Unlock()
	sortSessions(out)
	return out
}

func sortSessions(ss []*session) {
	sort.SliceStable(ss, func(i, j int) bool { return ss[i].record().CreatedAt.Before(ss[j].record().CreatedAt) })
}

// Target implements messaging.Directory: the state of one session, from memory only.
func (d hostDirectory) Target(seat, session string) string {
	s := d.h.session(session)
	if s == nil {
		return messaging.ReasonUnknownSession
	}
	return d.h.targetState(s, seat)
}

// Resolve implements messaging.Directory: the seat's only open session, if it is assigned. Never
// the free one of several: with more than one open session a seat-only message is ambiguous.
func (d hostDirectory) Resolve(seat string) (string, string) {
	live := d.h.liveSessions(seat)
	switch {
	case len(live) == 0:
		return "", messaging.ReasonNoOpenSession
	case len(live) > 1:
		return "", messaging.ReasonAmbiguous
	case !d.h.admitted(live[0].record()):
		return "", messaging.ReasonUnassigned
	}
	return live[0].record().ID, ""
}

// deliverPeer hands a batch to its session as one turn, or says why not. It never opens a
// session, never starts a paused one and never chooses another.
func (h *Host) deliverPeer(ctx context.Context, b messaging.Batch) (messaging.Outcome, error) {
	s := h.session(b.Session)
	if s == nil || s.record().Seat != b.To {
		return messaging.Outcome{Result: messaging.OutHeld, Reason: messaging.ReasonUnknownSession}, nil
	}
	return s.submitPeer(ctx, chat.Turn{Text: b.Text, Meta: b.Meta}, b.ID)
}

// submitPeer submits a peer turn to this session. The batch key is checked first: a batch this
// session already accepted answers delivered whatever its state now, so a retry never lands
// twice and an answer of busy or held always means nothing reached the session. Admission is
// checked under the queue lock, so an owner's Stop, Archive or Reset cannot slip in between.
func (s *session) submitPeer(ctx context.Context, tn chat.Turn, key string) (messaging.Outcome, error) {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	rec := s.record()
	for _, k := range rec.SendKeys {
		if k.Key == key {
			return messaging.Outcome{Result: messaging.OutDelivered, RunID: k.Result.RunID}, nil
		}
	}
	if s.h.closing.Load() {
		return messaging.Outcome{Result: messaging.OutBusy}, nil
	}
	switch st := s.h.targetState(s, rec.Seat); st {
	case messaging.TargetIdle:
	case messaging.TargetBusy:
		return messaging.Outcome{Result: messaging.OutBusy}, nil
	default:
		return messaging.Outcome{Result: messaging.OutHeld, Reason: st}, nil
	}
	conv := rec.ConversationID
	if conv == "" {
		v, err := s.h.svc.EnsureConversation(ctx, rec.ID)
		if err != nil {
			return messaging.Outcome{}, err
		}
		conv = v.ConversationID
		s.update(func(r *Record) { r.ConversationID = conv })
	}
	r, err := s.h.svc.Submit(ctx, conv, tn)
	switch {
	case errors.Is(err, chat.ErrBusy):
		return messaging.Outcome{Result: messaging.OutBusy}, nil
	case err != nil:
		// Unknown outcome (a conversation not found yet, the agent failing to start): the router
		// retries the same batch and marks it unknown after max_attempts.
		return messaging.Outcome{}, err
	}
	s.rememberKey(key, SendResult{Session: rec.ID, RunID: r.RunID})
	return messaging.Outcome{Result: messaging.OutDelivered, RunID: r.RunID}, nil
}

// sessionRow is one open session in list_seats: enough for a sender to name it. The title is
// for people; the id is the address.
type sessionRow struct {
	ID       string `json:"id"`
	Title    string `json:"title,omitempty"`
	State    string `json:"state"`
	Assigned bool   `json:"assigned"`
	Self     bool   `json:"self,omitempty"`
}

// sessionRows lists a seat's open sessions for list_seats.
func (h *Host) sessionRows(seat, self string) []sessionRow {
	var out []sessionRow
	for _, s := range h.liveSessions(seat) {
		st := s.status()
		out = append(out, sessionRow{ID: st.ID, Title: st.Title, State: st.State, Assigned: h.admitted(st.Record), Self: st.ID == self})
	}
	return out
}

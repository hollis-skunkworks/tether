package host

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
	libauth "github.com/hollis-labs/libs/security/auth"

	"github.com/hollis-skunkworks/tether/internal/ledger"
	"github.com/hollis-skunkworks/tether/internal/lifecycle"
	"github.com/hollis-skunkworks/tether/internal/seats"
	"github.com/hollis-skunkworks/tether/internal/workspace"
	"github.com/hollis-skunkworks/tether/internal/wsfacts"
)

// The launch API (/launch/v1, scope tether.launch) is the narrow surface Ops uses to start and
// steer sessions. It is the Seat Host session routes reduced to what a launcher needs, with
// three differences:
//
//   - open is idempotent on launch_id (a retry returns the same session) and records the launch's
//     context, which the agent receives as TETHER_* environment variables;
//
//   - status is a redacted view: no per-session credentials, shim paths or retry keys;
//
//   - close works only for sessions the same principal opened (the ledger), and never purges.
//
//     GET    /launch/v1/seats                   seats, caps, open sessions
//     POST   /launch/v1/seats/{seat}/sessions   {launch_id, context?} -> session view (+ replayed)
//     POST   /launch/v1/seats/{seat}/send       {text, session, queue?, client_request_id?}; never opens a session
//     GET    /launch/v1/sessions/{id}           redacted view
//     DELETE /launch/v1/sessions/{id}           close; only a session this principal opened
//     GET    /launch/v1/events?after=N          lifecycle events of this principal's launches
type Launcher struct {
	h        *Host
	journal  lifecycle.Reader
	launches *ledger.Launches
	term     TerminalHost // optional: seat-less terminal launches

	mu    sync.Mutex
	locks map[string]*sync.Mutex // per launch key: serializes concurrent opens of one launch
}

// TerminalHost is the terminal side of a seat-less launch (internal/terminalhost), wired by the
// command so this package does not depend on it.
type TerminalHost interface {
	LaunchTerminal(ctx context.Context, id, label, adapter, dir string, env []string, launchID string, context map[string]string, ws string) (map[string]any, error)
	TerminalStatus(ctx context.Context, id string) (map[string]any, error)
	TerminalControl(ctx context.Context, id, op string, hold bool) (map[string]any, error)
	TerminalCapabilities() map[string]string
	NewTerminalID() string
}

// SetTerminal enables runtime.transport "terminal" on POST /launch/v1/sessions.
func (l *Launcher) SetTerminal(t TerminalHost) { l.term = t }

// NewLauncher opens the write-ahead launch ledger (<journal dir>/launches.jsonl; the earlier
// after-the-fact ledger lines in the same file are read as started launches). journal may be nil
// (the events route then reports none).
func (h *Host) NewLauncher(journal lifecycle.Reader) (*Launcher, error) {
	launches, err := ledger.OpenLaunches(filepath.Join(h.cfg.JournalDir, "launches.jsonl"))
	if err != nil {
		return nil, fmt.Errorf("launch ledger: %w", err)
	}
	if journal != nil {
		h.SetJournal(journal)
	}
	l := &Launcher{h: h, journal: journal, launches: launches, locks: map[string]*sync.Mutex{}}
	// The ledger follows the session: started, failed to start, closed.
	h.cfg.Lifecycle.Subscribe("launch-ledger", lifecycle.SubscriberFunc(l.follow), lifecycle.Started, lifecycle.Closed)
	return l, nil
}

// follow moves a launch's ledger state with its session's lifecycle.
func (l *Launcher) follow(_ context.Context, e lifecycle.Event) error {
	en, ok := l.launches.BySession(e.Session)
	if !ok {
		return nil
	}
	switch e.Kind {
	case lifecycle.Started:
		if en.State == ledger.LaunchReserved || en.State == ledger.LaunchPrepared || en.State == ledger.LaunchFailed {
			_, err := l.launches.Transition(en.Namespace, en.LaunchID, ledger.LaunchStarted, "")
			return err
		}
	case lifecycle.Closed:
		// A failed launch keeps its outcome when its session is archived (the failure is what a
		// retry must see); anything else becomes closed.
		if en.State != ledger.LaunchClosed && en.State != ledger.LaunchFailed {
			_, err := l.launches.Transition(en.Namespace, en.LaunchID, ledger.LaunchClosed, "")
			return err
		}
	}
	return nil
}

func (l *Launcher) owner(session string) (ledger.Launch, bool) { return l.launches.BySession(session) }

// LaunchGrant lets one authenticated principal act on sessions another principal launched. It is
// explicit configuration (tether.launch_grants), never inferred from a key's name or a consumer's
// kind. Access is "read" (view, checkpoints, turns, events) or "control" (read plus every control
// route, seat send and close). A grant is not an administrator or installation right and does not
// reach sessions the owner did not launch.
type LaunchGrant struct {
	Grantee string `json:"grantee"`
	Owner   string `json:"owner"`
	Access  string `json:"access"`
}

// Validate refuses a grant that is incomplete, wildcard or of an unknown access level.
func (g LaunchGrant) Validate() error {
	if g.Grantee == "" || g.Owner == "" || strings.ContainsAny(g.Grantee+g.Owner, "*?") {
		return fmt.Errorf("%w: a launch grant names one grantee and one owner principal, no wildcard", ErrInvalid)
	}
	if !ValidPrincipal(g.Grantee) || !ValidPrincipal(g.Owner) {
		return fmt.Errorf("%w: a launch grant names authenticated principals, not %q or %q", ErrInvalid, "anonymous", libauth.OffModePrincipalID)
	}
	if g.Grantee == g.Owner {
		return fmt.Errorf("%w: a launch grant to the owner itself is meaningless", ErrInvalid)
	}
	if g.Access != "read" && g.Access != "control" {
		return fmt.Errorf("%w: launch grant access is read or control", ErrInvalid)
	}
	return nil
}

// ownerOf is the principal a session belongs to for access: the launch ledger's owner, or, for a
// session with no launch record, the guard-verified tether.session principal that opened it through
// the owner or chat routes (Record.OpenedBy). A session with neither (a background open, a record
// from before opened_by existed, an open with no authenticated guard) belongs to no one.
func (l *Launcher) ownerOf(session string) (string, bool) {
	if e, ok := l.owner(session); ok {
		return e.Namespace, true
	}
	if s := l.h.session(session); s != nil {
		if by := s.record().OpenedBy; ValidPrincipal(by) {
			return by, true
		}
	}
	return "", false
}

// can reports whether principal me may read (control false) or control (control true) a session:
// its owner (ownerOf), or a grantee of that owner.
//
// With OpenOwnership (auth not enforcing) every caller may read and control every session: the host's
// agents all act for its one owner, and consumers scope themselves with the consumer guard.
func (l *Launcher) can(me, session string, control bool) bool {
	if l.h.cfg.OpenOwnership {
		return true
	}
	owner, ok := l.ownerOf(session)
	if !ok {
		return false
	}
	return l.canOwner(me, owner, control)
}

func (l *Launcher) canOwner(me, owner string, control bool) bool {
	if me == owner || l.h.cfg.OpenOwnership {
		return true
	}
	for _, g := range l.h.cfg.LaunchGrants {
		if g.Grantee == me && g.Owner == owner && (g.Access == "control" || !control) {
			return true
		}
	}
	return false
}

// readable gates a read of one session; a session the caller cannot read answers exactly like one
// that does not exist, so ids are not probed across consumers.
func (l *Launcher) readable(w http.ResponseWriter, r *http.Request, id string) bool {
	if l.can(principalID(r), id, false) {
		return true
	}
	writeErr(w, chat.ErrNotFound)
	return false
}

func (l *Launcher) launchLock(key string) *sync.Mutex {
	l.mu.Lock()
	defer l.mu.Unlock()
	m := l.locks[key]
	if m == nil {
		m = &sync.Mutex{}
		l.locks[key] = m
	}
	return m
}

var (
	senderRE   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:@/-]{0,63}$`)
	launchIDRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{2,126}$`)
	ctxKeyRE   = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)
)

// principalID is who the guard authenticated; without a guard (a local test) it is "anonymous".
func principalID(r *http.Request) string {
	if p, ok := libauth.FromContext(r.Context()); ok && p.ID != "" {
		return p.ID
	}
	return "anonymous"
}

// LauncherView is a session as a launcher sees it. It carries no credential, shim path, native
// reference or retry key.
type LauncherView struct {
	ID           string            `json:"id"`
	Seat         string            `json:"seat"`
	LaunchID     string            `json:"launch_id,omitempty"`
	State        string            `json:"state"`
	CreatedAt    time.Time         `json:"created_at"`
	StartedAt    *time.Time        `json:"started_at,omitempty"` // the current incarnation
	LastEventAt  *time.Time        `json:"last_event_at,omitempty"`
	ProcessAlive bool              `json:"process_alive"`
	ActiveRun    string            `json:"active_run,omitempty"`
	Queued       int               `json:"queued"`
	LastStatus   string            `json:"last_status,omitempty"`
	Closed       bool              `json:"closed,omitempty"`
	TokenJTI     string            `json:"token_jti,omitempty"`
	Facts        map[string]string `json:"facts,omitempty"`
	Replayed     bool              `json:"replayed,omitempty"`
	// Address: what a router needs to map a handle, workstream or correlation to this session.
	Title      string            `json:"title,omitempty"`
	Context    map[string]string `json:"context,omitempty"` // workstream_id, correlation_id, author_name, ...
	ObservedAt time.Time         `json:"observed_at"`
}

func viewOf(st Status) LauncherView {
	v := LauncherView{ID: st.ID, Seat: st.Seat, LaunchID: st.LaunchID, State: st.State, CreatedAt: st.CreatedAt, StartedAt: st.StartedAt,
		LastEventAt: st.LastEventAt, ProcessAlive: st.PID != 0, ActiveRun: st.ActiveRun, Queued: len(st.Queue), LastStatus: st.LastError, Closed: st.Archived,
		Title: st.Title, Context: st.LaunchContext, ObservedAt: time.Now().UTC()}
	if len(st.LaunchFacts) > 0 {
		v.Facts = st.LaunchFacts
		v.TokenJTI = st.LaunchFacts["token_jti"]
	}
	return v
}

type seatRow struct {
	Seat        string `json:"seat"`
	Shape       string `json:"shape"`
	Model       string `json:"model,omitempty"`
	MaxSessions int    `json:"max_sessions"`
	// Runtimes are the seat's runtime_choices a launch may pick with choice (the default first).
	Runtimes []RuntimeOption `json:"runtimes,omitempty"`
	Open     int             `json:"open_sessions"`
	Sessions []sessionRef    `json:"sessions"`
}
type sessionRef struct {
	ID    string `json:"id"`
	State string `json:"state"`
}

// Handler serves the launch API with its paths relative to /launch/v1.
func (l *Launcher) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /seats", func(w http.ResponseWriter, r *http.Request) { l.seats(w, r, principalID(r)) })
	mux.HandleFunc("POST /seats/{seat}/sessions", l.open)
	mux.HandleFunc("POST /seats/{seat}/send", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Text            string `json:"text"`
			Session         string `json:"session"`
			Queue           bool   `json:"queue"`
			ClientRequestID string `json:"client_request_id"`
			Sender          string `json:"sender"` // a label for a service sender, shown to the recipient
			// Mode steer puts text into the active run; Fallback (queue|interrupt) applies when the agent
			// cannot take a steer. Empty mode: queue picks queue or now, as before.
			Mode     string `json:"mode"`
			Fallback string `json:"fallback"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&body); err != nil || strings.TrimSpace(body.Text) == "" || body.Session == "" ||
			(body.Sender != "" && !senderRE.MatchString(body.Sender)) {
			writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": "body: {text, session, queue?, client_request_id?, sender?}; sender is a label of at most 64 characters [A-Za-z0-9._:@/-]"})
			return
		}
		text := body.Text
		if body.Sender != "" {
			text = "[from " + body.Sender + "]\n" + text
		}
		// A launcher steers only a session it launched (or holds a control grant on); anything else
		// answers as a session that does not exist.
		if !l.can(principalID(r), body.Session, true) {
			writeJSON(w, http.StatusNotFound, map[string]any{"result": "refused", "code": "not_found", "message": "no such session of this seat"})
			return
		}
		if body.Mode == "steer" {
			if st, err := l.h.Status(body.Session); err != nil || st.Seat != r.PathValue("seat") {
				writeJSON(w, http.StatusNotFound, map[string]any{"result": "refused", "code": "not_found", "message": "no such session of this seat"})
				return
			}
			if err := l.h.guardSession(r.Context(), body.Session); err != nil {
				writeGuardErr(w, err)
				return
			}
			res, applied, err := l.h.SteerOr(r.Context(), body.Session, text, body.ClientRequestID, body.Fallback)
			if err != nil {
				code, status, result := sendErr(err)
				writeJSON(w, status, map[string]any{"result": result, "code": code, "message": err.Error(), "session": body.Session, "turn_id": res.TurnID})
				return
			}
			out := map[string]any{"result": "steered", "session": body.Session, "turn_id": res.TurnID, "message_id": res.RunID}
			if applied != "" {
				out["result"], out["fallback"] = "delivered", applied
				if res.Queued {
					out["result"], out["message_id"] = "queued", res.QueueID
				}
			}
			if res.Duplicate {
				out["duplicate"] = true
			}
			writeJSON(w, 202, out)
			return
		}
		if body.Mode != "" && body.Mode != "now" && body.Mode != "queue" || body.Fallback != "" && body.Mode != "steer" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": "mode is now, queue or steer; fallback (queue|interrupt) goes with mode steer"})
			return
		}
		if body.Mode == "queue" {
			body.Queue = true
		}
		// A launcher steers an existing session; it never opens one through send.
		result, err := l.h.SendToSeatOpts(r.Context(), r.PathValue("seat"), SendOpts{Text: text, Session: body.Session, Queue: body.Queue, Start: false, RequestID: body.ClientRequestID})
		switch {
		case errors.Is(err, chat.ErrNotFound):
			writeJSON(w, http.StatusNotFound, map[string]any{"result": "refused", "code": "not_found", "message": "no such session of this seat"})
		case errors.Is(err, ErrNoOpenSession):
			writeJSON(w, http.StatusConflict, map[string]any{"result": "refused", "code": "no_open_session", "message": "no such open session"})
		case errors.Is(err, chat.ErrBusy):
			writeJSON(w, http.StatusConflict, map[string]any{"result": "refused", "code": "run_active", "message": "the agent is busy with a turn; try again when it finishes", "session": result.Session})
		case errors.Is(err, ErrMaintenance):
			writeJSON(w, http.StatusConflict, map[string]any{"result": "held", "code": "maintenance_hold", "message": "the session is held for maintenance; the turn was not accepted", "session": result.Session})
		case errors.Is(err, ErrConflict):
			writeJSON(w, http.StatusConflict, map[string]any{"result": "refused", "code": "session_closed", "message": "the session is closed", "session": result.Session})
		case errors.Is(err, ErrQueueFull):
			// Same code as before the turn ledger (ErrLimit, 409 session_limit) so callers keep working.
			writeJSON(w, http.StatusConflict, map[string]any{"result": "refused", "code": "session_limit", "message": err.Error(), "session": result.Session, "turn_id": result.TurnID})
		case err != nil:
			code, status, res := sendErr(err)
			writeJSON(w, status, map[string]any{"result": res, "code": code, "message": err.Error(), "session": result.Session, "turn_id": result.TurnID})
		default:
			out := map[string]any{"result": "delivered", "session": result.Session, "queued": result.Queued, "message_id": result.RunID, "turn_id": result.TurnID}
			if result.Queued {
				out["result"], out["message_id"] = "queued", result.QueueID
			}
			if result.Duplicate {
				out["duplicate"] = true
			}
			writeJSON(w, 202, out)
		}
	})
	mux.HandleFunc("GET /sessions", func(w http.ResponseWriter, r *http.Request) { l.sessionsList(w, r, false) })
	mux.HandleFunc("GET /sessions/{id}", func(w http.ResponseWriter, r *http.Request) { l.sessionGet(w, r, false) })
	mux.HandleFunc("DELETE /sessions/{id}", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": "no query on close"})
			return
		}
		id, me := r.PathValue("id"), principalID(r)
		if !l.can(me, id, true) {
			writeJSON(w, http.StatusForbidden, map[string]any{"code": "forbidden", "message": "a launcher closes only sessions it opened"})
			return
		}
		if err := l.h.ArchiveBy(id, me); err != nil {
			writeErr(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /events", func(w http.ResponseWriter, r *http.Request) { l.eventsList(w, r, false) })
	l.engineRoutes(mux)
	return mux
}

// PresenceHandler is the read-only surface for routers and monitors (/presence/v1, scope
// tether.presence): seats, presence, one session, the lifecycle events of every launch, and the facts
// of a prepared workspace source inside the host's fact roots. It has no route that opens, sends,
// closes or otherwise changes anything.
func (l *Launcher) PresenceHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /seats", func(w http.ResponseWriter, r *http.Request) { l.seats(w, r, "") })
	mux.HandleFunc("GET /sessions", func(w http.ResponseWriter, r *http.Request) { l.sessionsList(w, r, true) })
	mux.HandleFunc("GET /sessions/{id}", func(w http.ResponseWriter, r *http.Request) { l.sessionGet(w, r, true) })
	mux.HandleFunc("GET /events", func(w http.ResponseWriter, r *http.Request) { l.eventsList(w, r, true) })
	mux.HandleFunc("GET /workspaces", l.workspaceFacts)
	return mux
}

// workspaceFacts reports a prepared workspace source on this host (?source=<absolute path>): its
// MIRROR.json and each mirrored repo's HEAD and dirty count, for a launcher's preflight on a
// remote host. It reads only sources inside the configured fact roots and changes nothing.
func (l *Launcher) workspaceFacts(w http.ResponseWriter, r *http.Request) {
	rep, err := wsfacts.Observe(r.Context(), l.h.cfg.WorkspaceFactRoots, r.URL.Query().Get("source"))
	switch {
	case err == nil:
		writeJSON(w, http.StatusOK, rep)
	case errors.Is(err, wsfacts.ErrNotConfigured):
		writeJSON(w, http.StatusNotFound, map[string]any{"code": "not_configured", "message": err.Error()})
	case errors.Is(err, wsfacts.ErrOutsideRoots):
		writeJSON(w, http.StatusForbidden, map[string]any{"code": "outside_fact_roots", "message": err.Error()})
	case errors.Is(err, wsfacts.ErrNotFound):
		writeJSON(w, http.StatusNotFound, map[string]any{"code": "source_not_found", "message": err.Error()})
	case errors.Is(err, wsfacts.ErrInvalid):
		writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": err.Error()})
	default:
		writeErr(w, err)
	}
}

// seats lists the seats. Capacity (open_sessions) is host-wide so a launcher can tell whether a launch
// fits; the session ids are those the caller may read, or every one for the presence surface (me "").
func (l *Launcher) seats(w http.ResponseWriter, r *http.Request, me string) {
	views, err := l.h.Seats()
	if err != nil {
		writeErr(w, err)
		return
	}
	rows := make([]seatRow, 0, len(views))
	only := guardFilter(r.Context())
	for _, v := range views {
		row := seatRow{Seat: v.Seat, Shape: v.Shape, Model: v.Model, MaxSessions: v.MaxSessions, Runtimes: v.Runtimes, Sessions: []sessionRef{}}
		for _, s := range v.Sessions {
			if s.Archived {
				continue
			}
			row.Open++
			if (me == "" || l.can(me, s.ID, false)) && (only == "" || s.LaunchContext["consumer"] == only) {
				row.Sessions = append(row.Sessions, sessionRef{ID: s.ID, State: s.State})
			}
		}
		rows = append(rows, row)
	}
	host, _ := os.Hostname()
	writeJSON(w, 200, map[string]any{"host": host, "seats": rows})
}

// sessionsList is presence: every open session of this host with its state and when it was observed. It
// reads the host's own table, so an empty list means none is live (not "unknown"), and it never starts
// or wakes a session.
func (l *Launcher) sessionsList(w http.ResponseWriter, r *http.Request, presence bool) {
	q := r.URL.Query()
	includeClosed := q.Get("include_closed") == "1"
	cf := contextFilter(q)
	if f := guardFilter(r.Context()); f != "" {
		cf["consumer"] = f
	}
	views := []LauncherView{}
	l.h.mu.Lock()
	ss := make([]*session, 0, len(l.h.sessions))
	for _, s := range l.h.sessions {
		ss = append(ss, s)
	}
	l.h.mu.Unlock()
	for _, s := range ss {
		st := s.status()
		if st.Archived && !includeClosed {
			continue
		}
		if !presence && !l.can(principalID(r), st.ID, false) {
			continue
		}
		if v := q.Get("seat"); v != "" && st.Seat != v {
			continue
		}
		if v := q.Get("state"); v != "" && st.State != v {
			continue
		}
		if v := q.Get("launch_id"); v != "" && st.LaunchID != v {
			continue
		}
		if v := q.Get("workstream_id"); v != "" && st.LaunchContext["workstream_id"] != v {
			continue
		}
		if v := q.Get("task_id"); v != "" && st.LaunchContext["task_id"] != v {
			continue
		}
		if v := q.Get("role"); v != "" && st.LaunchContext["role"] != v {
			continue
		}
		if v := q.Get("correlation_id"); v != "" && st.LaunchContext["correlation_id"] != v {
			continue
		}
		if !matchContext(st.LaunchContext, cf) {
			continue
		}
		views = append(views, viewOf(st))
	}
	sort.Slice(views, func(i, j int) bool { return views[i].CreatedAt.Before(views[j].CreatedAt) })
	host, _ := os.Hostname()
	writeJSON(w, 200, map[string]any{"host": host, "observed_at": time.Now().UTC(), "stale_after_seconds": 30, "complete": true, "sessions": views})
}

// sessionGet is inspection, never a wake. A launcher gets the full receipt of a session it may read;
// the presence surface (presence true) gets only the redacted launcher view.
func (l *Launcher) sessionGet(w http.ResponseWriter, r *http.Request, presence bool) {
	id := r.PathValue("id")
	if !presence && !l.readable(w, r, id) {
		return
	}
	st, err := l.h.Status(id)
	if err != nil {
		if l.term != nil {
			if ts, terr := l.term.TerminalStatus(r.Context(), id); terr == nil {
				en, _ := l.owner(id)
				if presence {
					writeJSON(w, 200, map[string]any{"id": id, "transport": "terminal", "launch_id": en.LaunchID, "launch_state": en.State, "observed_at": time.Now().UTC()})
					return
				}
				writeJSON(w, 200, map[string]any{"id": id, "transport": "terminal", "launch_id": en.LaunchID, "launch_state": en.State,
					"terminal": ts, "controls": l.term.TerminalCapabilities(), "observed_at": time.Now().UTC()})
				return
			}
		}
		writeErr(w, err)
		return
	}
	if presence {
		writeJSON(w, 200, viewOf(st))
		return
	}
	en, _ := l.owner(id)
	writeJSON(w, 200, l.receipt(st, en, false))
}

// eventsList serves lifecycle events: of this principal's launches, or of every launch (all) for a
// read-only presence key.
func (l *Launcher) eventsList(w http.ResponseWriter, r *http.Request, all bool) {
	if l.journal == nil {
		writeJSON(w, 200, map[string]any{"events": []any{}, "next": 0, "epoch": "", "missed": false})
		return
	}
	after, _ := strconv.ParseUint(r.URL.Query().Get("after"), 10, 64)
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	me := principalID(r)
	cf := contextFilter(r.URL.Query())
	if f := guardFilter(r.Context()); f != "" {
		cf["consumer"] = f
	}
	evs, last, missed := l.journal.Since(after, limit, func(e lifecycle.Event) bool {
		if !matchContext(e.Context, cf) {
			return false
		}
		if all {
			return true
		}
		// Access: ownerOf (ledger owner, else a verified opened_by), so grants reach chat- and MCP-opened
		// sessions. Output shaping below (launcherEntries) deliberately keeps the ledger-only owner: only the
		// ledgered launch owner gets the native ref. Do not unify the two.
		if l.h.cfg.OpenOwnership {
			return true
		}
		o, ok := l.ownerOf(e.Session)
		return ok && l.canOwner(me, o, false)
	})
	if evs == nil {
		evs = []lifecycle.Entry{}
	}
	if all {
		evs = presenceEntries(evs)
	} else {
		evs = l.launcherEntries(me, evs)
	}
	writeJSON(w, 200, map[string]any{"events": evs, "next": last, "epoch": l.journal.Epoch(), "missed": missed})
}

// Event redaction by reader (the journal itself is never changed):
//   - the launch owner (the principal that launched the session, per the ledger) reads the event as recorded;
//   - any other launch-API reader (a grantee) gets the transcript locator without its native session
//     reference (the "#native=" fragment);
//   - a presence reader additionally gets no principal, and a closing principal in actor reads "launcher"
//     ("owner" and "system" are kept).

// launcherEntries shapes entries for launch-API reader me.
func (l *Launcher) launcherEntries(me string, evs []lifecycle.Entry) []lifecycle.Entry {
	out := make([]lifecycle.Entry, len(evs))
	for i, e := range evs {
		if o, ok := l.owner(e.Session); !ok || o.Namespace != me {
			e.TranscriptRef = withoutNativeRef(e.TranscriptRef)
		}
		out[i] = e
	}
	return out
}

// presenceEntries shapes entries for a presence reader, who owns none of them.
func presenceEntries(evs []lifecycle.Entry) []lifecycle.Entry {
	out := make([]lifecycle.Entry, len(evs))
	for i, e := range evs {
		e.TranscriptRef = withoutNativeRef(e.TranscriptRef)
		e.Principal = ""
		if e.Actor != "" && e.Actor != "owner" && e.Actor != "system" {
			e.Actor = "launcher"
		}
		out[i] = e
	}
	return out
}

// withoutNativeRef keeps a transcript locator's host and log path and drops its fragment (#native=<ref>).
func withoutNativeRef(ref string) string {
	if j := strings.Index(ref, "#"); j >= 0 {
		return ref[:j]
	}
	return ref
}

type openBody struct {
	LaunchID string            `json:"launch_id"`
	Context  map[string]string `json:"context"`
	Wait     *int              `json:"wait_seconds"` // how long to wait for the first start (default 25, 0: do not wait)
	// Engine options, also on the seat route: start false prepares without starting; workspace
	// selects a private workspace; predecessor and handoff make a successor launch.
	Start       *bool          `json:"start"`
	Workspace   *workspaceBody `json:"workspace"`
	Predecessor *Predecessor   `json:"predecessor"`
	Handoff     string         `json:"handoff"`
	Runtime     *RuntimeSpec   `json:"runtime"` // POST /sessions only
	// Choice picks among a configured seat's runtime_choices {runtime, model?, effort?} (seat route, or
	// POST /sessions with seat). Distinct from runtime, the seat-less spec. Nil: the seat's default.
	Choice *seats.Choice `json:"choice"`
	Seat   string        `json:"seat"` // POST /sessions only: launch a configured seat
	// FirstTurn is delivered once the session starts (with start:false, after POST start), persisted in the turn ledger first (its id is
	// client_request_id, default the launch_id). File is read from the planted work tree, so a
	// private assignment reaches the agent verbatim without passing through the caller's prompt.
	FirstTurn *firstTurnBody `json:"first_turn"`
}

type firstTurnBody struct {
	Text            string `json:"text,omitempty"`
	File            string `json:"file,omitempty"`
	ClientRequestID string `json:"client_request_id,omitempty"`
}

type workspaceBody struct {
	Mode            string               `json:"mode"`
	Source          string               `json:"source,omitempty"`
	Staging         string               `json:"staging,omitempty"`
	Resources       []workspace.Resource `json:"resources,omitempty"`
	Exclude         []string             `json:"exclude,omitempty"`
	RequireEnforced bool                 `json:"require_enforced,omitempty"`
}

func (w *workspaceBody) request() (*workspace.Request, error) {
	if w == nil {
		return nil, nil
	}
	req := &workspace.Request{Source: w.Source, Staging: w.Staging, Resources: w.Resources, Exclude: w.Exclude, RequireEnforced: w.RequireEnforced}
	switch w.Mode {
	case "new", "":
		req.Mode = workspace.ModeNew
	case "prepared":
		req.Mode = workspace.ModePrepared
	case "staged":
		req.Mode = workspace.ModeStaged
	default:
		return nil, fmt.Errorf("%w: workspace.mode is new, prepared or staged", ErrInvalid)
	}
	return req, nil
}

func (b *openBody) validate(needLaunchID bool) error {
	if ft := b.FirstTurn; ft != nil {
		if (ft.Text == "") == (ft.File == "") {
			return errors.New("first_turn needs exactly one of text or file")
		}
		if ft.File != "" && (filepath.IsAbs(ft.File) || !filepath.IsLocal(ft.File)) {
			return errors.New("first_turn.file is a path relative to the workspace work dir")
		}
		if ft.ClientRequestID != "" && !launchIDRE.MatchString(ft.ClientRequestID) {
			return errors.New("first_turn.client_request_id: 3 to 127 characters of A-Z a-z 0-9 . _ : -")
		}
	}
	if b.Choice != nil && b.Runtime != nil {
		return errors.New("choice picks a configured seat's runtime; a seat-less runtime spec takes none")
	}
	if (needLaunchID || b.LaunchID != "") && !launchIDRE.MatchString(b.LaunchID) {
		return errors.New("launch_id 3 to 127 characters of A-Z a-z 0-9 . _ : -")
	}
	return ValidateContext(b.Context)
}

// ValidateContext is the one rule for caller-supplied session context (launch, owner and chat opens):
// at most MaxContextEntries keys of [a-z][a-z0-9_]*, each value one line of at most 200 characters.
func ValidateContext(c map[string]string) error {
	if len(c) > MaxContextEntries {
		return fmt.Errorf("at most %d context entries", MaxContextEntries)
	}
	for k, v := range c {
		if !ctxKeyRE.MatchString(k) || len(v) > 200 || strings.ContainsAny(v, "\r\n\x00") {
			return errors.New("context keys are [a-z][a-z0-9_]*, values one line of at most 200 characters")
		}
	}
	return nil
}

// open is the seat route: POST /launch/v1/seats/{seat}/sessions. Every launch is a new instance.
func (l *Launcher) open(w http.ResponseWriter, r *http.Request) {
	var b openBody
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&b); err != nil || b.Runtime != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": "body: {launch_id, choice?: {runtime, model?, effort?}, context?, wait_seconds?, start?, workspace?, predecessor?, handoff?, first_turn?}"})
		return
	}
	if err := b.validate(true); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": err.Error()})
		return
	}
	b.Seat = r.PathValue("seat")
	l.launch(w, r, b)
}

// create is the seat-less route: POST /launch/v1/sessions with a runtime (or a configured seat).
// Without a launch_id every call starts a fresh instance.
func (l *Launcher) create(w http.ResponseWriter, r *http.Request) {
	var b openBody
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&b); err != nil || (b.Runtime == nil) == (b.Seat == "") {
		writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request",
			"message": "body: {launch_id?, runtime: {adapter, transport?, model?, effort?, permission_mode?, label?, env?, env_files?, mcp_config?} | seat, choice?: {runtime, model?, effort?} (with seat), workspace?: {mode: new|prepared|staged, source?, staging?, resources?, exclude?, require_enforced?}, context?, start?, wait_seconds?, predecessor?, handoff?}"})
		return
	}
	if err := b.validate(false); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": err.Error()})
		return
	}
	l.launch(w, r, b)
}

// launch runs one launch request through the write-ahead ledger: the request fingerprint and the
// session id are persisted before anything is created; a retry with the same launch_id returns
// that session and its current outcome (including a failure or closure); changed input under the
// same launch_id is a conflict.
func (l *Launcher) launch(w http.ResponseWriter, r *http.Request, b openBody) {
	me := principalID(r)
	wsReq, err := b.Workspace.request()
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": err.Error()})
		return
	}
	terminal := b.Runtime != nil && b.Runtime.Transport == "terminal"
	label := b.Seat
	if b.Runtime != nil {
		if label = b.Runtime.Label; label == "" {
			label = b.Runtime.Adapter
		}
		if !labelRE.MatchString(label) {
			writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": "runtime.label (or adapter) must match [a-z0-9][a-z0-9-]{0,62}"})
			return
		}
	}
	fp, err := requestFingerprint(b)
	if err != nil {
		writeErr(w, err)
		return
	}
	launchID := b.LaunchID
	if launchID == "" {
		launchID = "auto-" + newTurnID()[5:] // no retry key: a fresh instance, still recorded before spawning
	}
	lock := l.launchLock(me + "\x00" + launchID)
	lock.Lock()
	defer lock.Unlock()
	newSession := func() string { return newID(label) }
	if terminal {
		if l.term == nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"code": "unsupported", "message": "terminal sessions need agents_outlive_host (the terminal shim)"})
			return
		}
		newSession = l.term.NewTerminalID
	}
	en, existing, err := l.launches.Reserve(me, launchID, fp, label, newSession)
	switch {
	case errors.Is(err, ledger.ErrConflict):
		writeJSON(w, http.StatusConflict, map[string]any{"code": "launch_conflict", "message": "this launch_id was used with different input; use a new launch_id", "session": en.Session})
		return
	case err != nil:
		writeErr(w, err)
		return
	}
	if existing && (en.State != ledger.LaunchReserved || l.exists(en.Session, terminal)) {
		l.replay(w, r, en, terminal)
		return
	}
	// Reserved and not yet created (first call, or a crash between reservation and creation): create
	// it now under the reserved id.
	start := b.Start == nil || *b.Start
	if terminal {
		l.launchTerminal(w, r, b, en, label, wsReq)
		return
	}
	// With a first turn the session is created held, the turn's text is resolved (a file from the
	// planted work tree), and only then is the agent started: incomplete input fails before any process.
	st, err := l.h.OpenSessionWith(r.Context(), b.Seat, LaunchOpts{LaunchID: launchID, Principal: VerifiedPrincipal(r.Context()), Context: b.Context, Instance: true, SessionID: en.Session,
		Spec: b.Runtime, Choice: b.Choice, Workspace: wsReq, Predecessor: b.Predecessor, Handoff: b.Handoff, HoldStart: !start || b.FirstTurn != nil})
	if err != nil {
		_, _ = l.launches.Transition(me, launchID, ledger.LaunchFailed, err.Error())
		en, _ = l.launches.Get(me, launchID)
		code, status := launchErrCode(err)
		writeJSON(w, status, map[string]any{"code": code, "message": err.Error(), "launch_id": launchID, "session": en.Session, "launch_state": en.State})
		return
	}
	en, _ = l.launches.Transition(me, launchID, ledger.LaunchPrepared, "")
	if b.FirstTurn != nil {
		text, err := l.firstTurnText(st, *b.FirstTurn)
		if err != nil {
			// Failed first, then archive: the archive's Closed event must not turn a failed launch into a
			// closed one (follow keeps failed), so a retry or replay reports the real outcome.
			_, _ = l.launches.Transition(me, launchID, ledger.LaunchFailed, "first_turn: "+err.Error())
			_ = l.h.ArchiveBy(st.ID, "system")
			en, _ = l.launches.Get(me, launchID)
			writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"code": "first_turn_unavailable", "message": err.Error(), "launch_id": launchID, "session": st.ID, "launch_state": en.State})
			return
		}
		if s := l.h.session(st.ID); s != nil {
			if start {
				s.update(func(r *Record) { r.HoldStart = false })
			} else {
				// Prepared (start:false): the first turn is accepted and queued now and delivered only
				// after POST /sessions/{id}/start, so a launcher can bind the launch first (for example
				// register its correlation and pass it as start context).
				s.pauseQueue(true)
			}
		}
		if err := l.deliverFirstTurn(r.Context(), st, launchID, *b.FirstTurn, text); err != nil {
			l.h.log.Warn("first turn not delivered", "session", st.ID, "err", err)
		}
		if cur, err := l.h.Status(st.ID); err == nil {
			st = cur // the receipt names the first turn and its state
		}
	}
	if start {
		st = l.waitStart(st, b.Wait)
	}
	en, _ = l.launches.Get(me, launchID)
	writeJSON(w, 200, l.receipt(st, en, false))
}

// requestFingerprint identifies a launch request's input: a retry under the same launch_id must
// match it. wait_seconds is not input (it only shapes the response).
func requestFingerprint(b openBody) (string, error) {
	in := map[string]any{"seat": b.Seat, "runtime": b.Runtime, "workspace": b.Workspace, "context": b.Context,
		"start": b.Start == nil || *b.Start, "predecessor": b.Predecessor, "handoff": b.Handoff, "first_turn": b.FirstTurn}
	if b.Choice != nil { // absent from older fingerprints: a launch without a choice keeps its fingerprint
		in["choice"] = b.Choice
	}
	return ledger.Fingerprint(in)
}

// exists reports whether the host has the session (for a reserved ledger entry after a crash).
func (l *Launcher) exists(id string, terminal bool) bool {
	if terminal {
		_, err := l.term.TerminalStatus(context.Background(), id)
		return err == nil
	}
	return l.h.session(id) != nil
}

// replay answers a retried launch with the session it created and its current outcome.
func (l *Launcher) replay(w http.ResponseWriter, r *http.Request, en ledger.Launch, terminal bool) {
	if terminal {
		st, err := l.term.TerminalStatus(r.Context(), en.Session)
		out := map[string]any{"id": en.Session, "launch_id": en.LaunchID, "launch_state": en.State, "replayed": true, "transport": "terminal"}
		if en.Error != "" {
			out["launch_error"] = en.Error
		}
		if err == nil {
			out["terminal"] = st
		}
		writeJSON(w, 200, out)
		return
	}
	st, err := l.h.Status(en.Session)
	if err != nil {
		// Recorded but never created, or purged: the outcome is the ledger's.
		writeJSON(w, 200, map[string]any{"id": en.Session, "launch_id": en.LaunchID, "launch_state": en.State, "launch_error": en.Error, "replayed": true, "closed": en.State == ledger.LaunchClosed})
		return
	}
	writeJSON(w, 200, l.receipt(st, en, true))
}

func (l *Launcher) waitStart(st Status, waitSeconds *int) Status {
	wait := 25 * time.Second
	if waitSeconds != nil && *waitSeconds >= 0 && *waitSeconds <= 60 {
		wait = time.Duration(*waitSeconds) * time.Second
	}
	deadline := time.Now().Add(wait)
	for time.Now().Before(deadline) {
		cur, err := l.h.Status(st.ID)
		if err != nil {
			break
		}
		st = cur
		if cur.StartedAt != nil || cur.LastError != "" || cur.State == StateCrashed {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if cur, err := l.h.Status(st.ID); err == nil {
		st = cur
	}
	if st.StartedAt == nil && st.LastError != "" {
		if en, ok := l.launches.BySession(st.ID); ok && en.State != ledger.LaunchStarted {
			_, _ = l.launches.Transition(en.Namespace, en.LaunchID, ledger.LaunchFailed, st.LastError)
		}
	}
	return st
}

func launchErrCode(err error) (string, int) {
	var adm *ErrAdmission
	switch {
	case errors.As(err, &adm):
		return "admission_refused", http.StatusTooManyRequests
	case errors.Is(err, ErrInvalid):
		return "invalid_request", http.StatusBadRequest
	case errors.Is(err, ErrConsumerRequired), errors.Is(err, ErrConsumerMismatch):
		return guardErrCode(err)
	case errors.Is(err, ErrWorkspace) && errors.Is(err, workspace.ErrProtectionUnsupported):
		return "protection_unsupported", http.StatusUnprocessableEntity
	case errors.Is(err, ErrWorkspace):
		return "workspace_failed", http.StatusUnprocessableEntity
	case errors.Is(err, chat.ErrNotFound):
		return "not_found", http.StatusNotFound
	case errors.Is(err, ErrConflict):
		return "conflict", http.StatusConflict
	}
	return "launch_failed", http.StatusInternalServerError
}

// seatSessions lists a seat's open (not archived) sessions.
func (h *Host) seatSessions(seat string) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var ids []string
	for id, s := range h.sessions {
		if r := s.record(); r.Seat == seat && !r.Archived {
			ids = append(ids, id)
		}
	}
	return ids
}

// deliverFirstTurn hands a launch's first turn to its session: accepted in the turn ledger (under
// client_request_id, default the launch id) before submission, queued behind the start. A file is
// read from the session's own work tree, never from a caller path.
func (l *Launcher) deliverFirstTurn(ctx context.Context, st Status, launchID string, ft firstTurnBody, text string) error {
	id := ft.ClientRequestID
	if id == "" {
		id = launchID
	}
	if s := l.h.session(st.ID); s != nil {
		s.update(func(r *Record) { r.FirstTurn = id })
	}
	_, err := l.h.SendToSeatOpts(ctx, st.Seat, SendOpts{Text: text, Session: st.ID, Queue: true, RequestID: id})
	return err
}

// firstTurnText resolves a launch's first turn: its text, or a file read from the session's own
// work tree (never a caller path), at most 1 MiB and not empty.
func (l *Launcher) firstTurnText(st Status, ft firstTurnBody) (string, error) {
	if ft.File == "" {
		return ft.Text, nil
	}
	if st.Workspace == nil {
		return "", fmt.Errorf("%w: first_turn.file needs a private workspace", ErrInvalid)
	}
	root, err := os.OpenRoot(st.Workspace.Work)
	if err != nil {
		return "", err
	}
	defer root.Close()
	f, err := root.Open(ft.File)
	if err != nil {
		return "", fmt.Errorf("first_turn.file %s: %w", ft.File, err)
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, 1<<20+1))
	if err != nil || len(b) > 1<<20 || strings.TrimSpace(string(b)) == "" {
		return "", fmt.Errorf("first_turn.file %s is unreadable, empty or larger than 1 MiB", ft.File)
	}
	return string(b), nil
}

// backfillPrincipals records the launch ledger's namespace as the principal of sessions recorded
// before Record.Principal existed (owners: session id -> namespace, from ledger.ReadLaunchOwners).
// New runs it right after loading sessions.json, before any reattach, start or hook binding, and
// persists the change durably (fsync); with nothing to backfill it fsyncs sessions.json and its directory
// as found (syncSnapshot), so principals an earlier process wrote but never synced count only once synced. A persist failure is returned (New decides whether the host may
// start) and stays on GET /health until a later persist succeeds; the backfilled principals are already
// in memory, so any later successful persist makes them durable.
//
// It trusts the ledger namespace for records without a principal (legacy records). That is sound with the
// stock libauth guard, which stamps a non-reserved principal id only after verifying it, so a namespace
// other than "", "anonymous" and the auth-off operator (ValidPrincipal) only exists for a verified caller.
// A custom guard that stamps non-reserved ids with Verified=false would break this: such a launch records
// no Principal when it opens, but its namespace is promoted to Principal here at the next start.
// TODO(follow-up): mark modern launches in the ledger so backfill only touches legacy records.
func (h *Host) backfillPrincipals(owners map[string]string) error {
	h.mu.Lock()
	all := make([]*session, 0, len(h.sessions))
	for _, s := range h.sessions {
		all = append(all, s)
	}
	h.mu.Unlock()
	backfilled, skipped := 0, 0
	for _, s := range all {
		if s.record().Principal != "" {
			continue
		}
		ns := owners[s.record().ID]
		if !ValidPrincipal(ns) { // the shared provenance rule: never "", "anonymous" or the auth-off operator
			skipped++ // no launch record (owner- or chat-opened) or no authenticated launcher
			continue
		}
		s.update(func(r *Record) { r.Principal = ns })
		backfilled++
	}
	var err error
	if backfilled > 0 {
		if err = h.persistDurable(); err != nil {
			err = fmt.Errorf("principal backfill of %d sessions not durable: %s: %w", backfilled, h.storePath(), err)
		} else {
			h.log.Info("backfilled session principals from the launch ledger", "sessions", backfilled)
		}
	} else if err = h.syncSnapshot(); err != nil {
		// Nothing to backfill, but the principals on disk may come from a snapshot an earlier process
		// renamed into place and never synced: one sync per start before durable can be reported.
		err = fmt.Errorf("principals on disk not durable: %s: %w", h.storePath(), err)
	}
	h.backfill.set(backfilled, skipped, err)
	return err
}

// backfillState is the principal backfill outcome GET /health reports (principal_backfill), so a deploy
// can check "principals durable" before it enables lifecycle_bindings.
type backfillState struct {
	mu         sync.Mutex
	backfilled int
	skipped    int
	err        string // "" when durable
}

func (b *backfillState) set(backfilled, skipped int, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.backfilled, b.skipped, b.err = backfilled, skipped, ""
	if err != nil {
		b.err = healthError(err)
	}
}

// pending reports a backfill whose principals are not yet durable.
func (b *backfillState) pending() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.err != ""
}

// fail records the error of a durable retry that did not succeed.
func (b *backfillState) fail(err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.err = healthError(err)
}

// durableNow clears a pending backfill error after a durable (fsynced) persist; true if one was cleared.
func (b *backfillState) durableNow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.err == "" {
		return false
	}
	b.err = ""
	return true
}

// PrincipalBackfill is the backfill outcome: {backfilled, skipped, durable, error}.
func (h *Host) PrincipalBackfill() map[string]any {
	b := &h.backfill
	b.mu.Lock()
	defer b.mu.Unlock()
	return map[string]any{"backfilled": b.backfilled, "skipped": b.skipped, "durable": b.err == "", "error": b.err}
}

// healthError names the failed write without absolute paths (GET /health needs no key).
func healthError(err error) string {
	var pe *os.PathError
	var le *os.LinkError
	switch {
	case errors.As(err, &pe):
		return "sessions.json not durable: " + pe.Op + " " + filepath.Base(pe.Path) + ": " + pe.Err.Error()
	case errors.As(err, &le):
		return "sessions.json not durable: " + le.Op + " " + filepath.Base(le.Old) + ": " + le.Err.Error()
	}
	return "sessions.json not durable"
}

// contextFilter is the session-context query filter on the session lists and event feeds of
// /launch/v1 and /presence/v1: context.<key>=<value> (key [a-z][a-z0-9_]*), with consumer=<value> as
// shorthand for context.consumer. It scopes a listing to one consumer's sessions; it is not an access check.
func contextFilter(q url.Values) map[string]string {
	f := map[string]string{}
	for k, vs := range q {
		if key, ok := strings.CutPrefix(k, "context."); ok && ctxKeyRE.MatchString(key) && len(vs) > 0 {
			f[key] = vs[0]
		}
	}
	if v := q.Get("consumer"); v != "" {
		f["consumer"] = v
	}
	return f
}

// matchContext is true when every filtered key has exactly that value in the session's context.
func matchContext(c, f map[string]string) bool {
	for k, v := range f {
		if c[k] != v {
			return false
		}
	}
	return true
}

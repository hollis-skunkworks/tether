package host

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
	libauth "github.com/hollis-labs/libs/security/auth"

	"github.com/hollis-skunkworks/tether/internal/lifecycle"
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
	h       *Host
	journal *lifecycle.Journal

	mu      sync.Mutex
	path    string
	byLaunc map[string]ledgerEntry // principal + "\x00" + launch_id
	bySess  map[string]ledgerEntry
	locks   map[string]*sync.Mutex // per launch key: serializes concurrent opens of one launch
}

type ledgerEntry struct {
	Principal string    `json:"principal"`
	LaunchID  string    `json:"launch_id"`
	Session   string    `json:"session"`
	Seat      string    `json:"seat"`
	At        time.Time `json:"at"`
}

// NewLauncher opens the launch ledger under the host's data root. journal may be nil (the events
// route then reports none).
func (h *Host) NewLauncher(journal *lifecycle.Journal) (*Launcher, error) {
	dir := filepath.Join(h.cfg.Root, "data")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	l := &Launcher{h: h, journal: journal, path: filepath.Join(dir, "launches.jsonl"), byLaunc: map[string]ledgerEntry{}, bySess: map[string]ledgerEntry{}, locks: map[string]*sync.Mutex{}}
	if f, err := os.Open(l.path); err == nil {
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 64<<10), 1<<20)
		for sc.Scan() {
			var e ledgerEntry
			if json.Unmarshal(sc.Bytes(), &e) == nil && e.Session != "" {
				l.byLaunc[e.Principal+"\x00"+e.LaunchID] = e
				l.bySess[e.Session] = e
			}
		}
		f.Close()
	}
	return l, nil
}

func (l *Launcher) record(e ledgerEntry) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	f, err := os.OpenFile(l.path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	raw, _ := json.Marshal(e)
	if _, err := f.Write(append(raw, '\n')); err != nil {
		return err
	}
	l.byLaunc[e.Principal+"\x00"+e.LaunchID] = e
	l.bySess[e.Session] = e
	return nil
}

func (l *Launcher) lookupLaunch(principal, launchID string) (ledgerEntry, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	e, ok := l.byLaunc[principal+"\x00"+launchID]
	return e, ok
}

func (l *Launcher) owner(session string) (ledgerEntry, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	e, ok := l.bySess[session]
	return e, ok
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
}

func viewOf(st Status) LauncherView {
	v := LauncherView{ID: st.ID, Seat: st.Seat, LaunchID: st.LaunchID, State: st.State, CreatedAt: st.CreatedAt, StartedAt: st.StartedAt,
		LastEventAt: st.LastEventAt, ProcessAlive: st.PID != 0, ActiveRun: st.ActiveRun, Queued: len(st.Queue), LastStatus: st.LastError, Closed: st.Archived}
	if len(st.LaunchFacts) > 0 {
		v.Facts = st.LaunchFacts
		v.TokenJTI = st.LaunchFacts["token_jti"]
	}
	return v
}

type seatRow struct {
	Seat        string       `json:"seat"`
	Shape       string       `json:"shape"`
	Model       string       `json:"model,omitempty"`
	MaxSessions int          `json:"max_sessions"`
	Open        int          `json:"open_sessions"`
	Sessions    []sessionRef `json:"sessions"`
}
type sessionRef struct {
	ID    string `json:"id"`
	State string `json:"state"`
}

// Handler serves the launch API with its paths relative to /launch/v1.
func (l *Launcher) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /seats", func(w http.ResponseWriter, r *http.Request) {
		views, err := l.h.Seats()
		if err != nil {
			writeErr(w, err)
			return
		}
		rows := make([]seatRow, 0, len(views))
		for _, v := range views {
			row := seatRow{Seat: v.Seat, Shape: v.Shape, Model: v.Model, MaxSessions: v.MaxSessions, Sessions: []sessionRef{}}
			for _, s := range v.Sessions {
				if !s.Archived {
					row.Sessions = append(row.Sessions, sessionRef{ID: s.ID, State: s.State})
				}
			}
			row.Open = len(row.Sessions)
			rows = append(rows, row)
		}
		host, _ := os.Hostname()
		writeJSON(w, 200, map[string]any{"host": host, "seats": rows})
	})
	mux.HandleFunc("POST /seats/{seat}/sessions", l.open)
	mux.HandleFunc("POST /seats/{seat}/send", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Text            string `json:"text"`
			Session         string `json:"session"`
			Queue           bool   `json:"queue"`
			ClientRequestID string `json:"client_request_id"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&body); err != nil || strings.TrimSpace(body.Text) == "" || body.Session == "" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": "body: {text, session, queue?, client_request_id?}"})
			return
		}
		// A launcher steers an existing session; it never opens one through send.
		result, err := l.h.SendToSeatOpts(r.Context(), r.PathValue("seat"), SendOpts{Text: body.Text, Session: body.Session, Queue: body.Queue, Start: false, RequestID: body.ClientRequestID})
		switch {
		case errors.Is(err, ErrNoOpenSession):
			writeJSON(w, http.StatusConflict, map[string]any{"code": "no_open_session", "message": "no such open session"})
		case errors.Is(err, chat.ErrBusy):
			writeJSON(w, http.StatusConflict, map[string]any{"code": "run_active", "message": "the agent is busy with a turn; try again when it finishes", "session": result.Session})
		case err != nil:
			writeErr(w, err)
		default:
			writeJSON(w, 202, map[string]any{"session": result.Session, "queued": result.Queued})
		}
	})
	mux.HandleFunc("GET /sessions/{id}", func(w http.ResponseWriter, r *http.Request) {
		st, err := l.h.Status(r.PathValue("id"))
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 200, viewOf(st))
	})
	mux.HandleFunc("DELETE /sessions/{id}", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": "no query on close"})
			return
		}
		id, me := r.PathValue("id"), principalID(r)
		e, ok := l.owner(id)
		if !ok || e.Principal != me {
			writeJSON(w, http.StatusForbidden, map[string]any{"code": "forbidden", "message": "a launcher closes only sessions it opened"})
			return
		}
		if err := l.h.ArchiveBy(id, me); err != nil {
			writeErr(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /events", func(w http.ResponseWriter, r *http.Request) {
		if l.journal == nil {
			writeJSON(w, 200, map[string]any{"events": []any{}, "next": 0, "epoch": "", "missed": false})
			return
		}
		after, _ := strconv.ParseUint(r.URL.Query().Get("after"), 10, 64)
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		me := principalID(r)
		evs, last, missed := l.journal.Since(after, limit, func(e lifecycle.Event) bool {
			o, ok := l.owner(e.Session)
			return ok && o.Principal == me
		})
		if evs == nil {
			evs = []lifecycle.Entry{}
		}
		writeJSON(w, 200, map[string]any{"events": evs, "next": last, "epoch": l.journal.Epoch(), "missed": missed})
	})
	return mux
}

type openBody struct {
	LaunchID string            `json:"launch_id"`
	Context  map[string]string `json:"context"`
	Wait     *int              `json:"wait_seconds"` // how long to wait for the first start (default 25, 0: do not wait)
}

func (l *Launcher) open(w http.ResponseWriter, r *http.Request) {
	var b openBody
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&b); err != nil || !launchIDRE.MatchString(b.LaunchID) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": "body: {launch_id, context?, wait_seconds?}; launch_id 3 to 127 characters of A-Z a-z 0-9 . _ : -"})
		return
	}
	if len(b.Context) > 8 {
		writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": "at most 8 context entries"})
		return
	}
	for k, v := range b.Context {
		if !ctxKeyRE.MatchString(k) || len(v) > 200 || strings.ContainsAny(v, "\r\n\x00") {
			writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": "context keys are [a-z][a-z0-9_]*, values one line of at most 200 characters"})
			return
		}
	}
	me, seatID := principalID(r), r.PathValue("seat")
	key := me + "\x00" + b.LaunchID
	lock := l.launchLock(key)
	lock.Lock()
	defer lock.Unlock()
	if e, ok := l.lookupLaunch(me, b.LaunchID); ok {
		st, err := l.h.Status(e.Session)
		switch {
		case err != nil || st.Archived:
			writeJSON(w, http.StatusConflict, map[string]any{"code": "launch_closed", "message": "this launch_id opened a session that is closed; use a new launch_id"})
		case e.Seat != seatID:
			writeJSON(w, http.StatusConflict, map[string]any{"code": "launch_conflict", "message": "this launch_id opened a session of another seat"})
		default:
			v := viewOf(st)
			v.Replayed = true
			writeJSON(w, 200, v)
		}
		return
	}
	st, err := l.h.OpenSessionWith(r.Context(), seatID, LaunchOpts{LaunchID: b.LaunchID, Context: b.Context})
	if err != nil {
		writeErr(w, err)
		return
	}
	if st.Seat != seatID || st.LaunchID != b.LaunchID {
		// A continuity seat hands back its one existing session: it is not this launch's.
		writeJSON(w, http.StatusConflict, map[string]any{"code": "continuity_seat", "message": "the seat keeps one session; a launch cannot own it"})
		return
	}
	if err := l.record(ledgerEntry{Principal: me, LaunchID: b.LaunchID, Session: st.ID, Seat: seatID, At: time.Now().UTC()}); err != nil {
		_ = l.h.ArchiveBy(st.ID, "system")
		writeJSON(w, http.StatusInternalServerError, map[string]any{"code": "ledger", "message": "could not record the launch; the session was closed"})
		return
	}
	wait := 25 * time.Second
	if b.Wait != nil && *b.Wait >= 0 && *b.Wait <= 60 {
		wait = time.Duration(*b.Wait) * time.Second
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
	writeJSON(w, 200, viewOf(st))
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

package ledger

import (
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"
)

// TurnState is where a turn is in delivery. Only the fingerprint of a turn's input is stored,
// never its text.
type TurnState string

const (
	TurnAccepted     TurnState = "accepted"     // persisted, not yet handed to the runtime
	TurnQueued       TurnState = "queued"       // held for the next turn
	TurnDispatched   TurnState = "dispatched"   // sent to the runtime, no ack yet
	TurnAcknowledged TurnState = "acknowledged" // runtime accepted the prompt / run started
	TurnCompleted    TurnState = "completed"
	TurnFailed       TurnState = "failed"
	TurnCancelled    TurnState = "cancelled"
	TurnRefused      TurnState = "refused"   // not admitted, nothing ran (busy, held, closed, admission refusal); Accept may re-admit it
	TurnUncertain    TurnState = "uncertain" // dispatched or acknowledged, then execution evidence was lost
)

// Terminal reports whether s is a final state.
func (s TurnState) Terminal() bool {
	return s == TurnCompleted || s == TurnFailed || s == TurnCancelled || s == TurnRefused
}

// turnTransitions are the moves Mark accepts. Leaving uncertain is only possible through
// Reconcile. A non-terminal state may also be re-marked as itself to update fields (RunID, ...).
var turnTransitions = map[TurnState][]TurnState{
	TurnAccepted:     {TurnQueued, TurnDispatched, TurnFailed, TurnCancelled, TurnRefused},
	TurnQueued:       {TurnDispatched, TurnCancelled, TurnFailed, TurnRefused},
	TurnDispatched:   {TurnAcknowledged, TurnCompleted, TurnFailed, TurnUncertain},
	TurnAcknowledged: {TurnCompleted, TurnFailed, TurnCancelled, TurnUncertain},
}

// Reconcile outcomes.
const (
	ResolveCompleted = "completed" // the turn did run: -> completed
	ResolveNotRun    = "not_run"   // the turn did not run: -> failed
	ResolveRetry     = "retry"     // -> failed; the caller resubmits under a NEW turn id
)

// Turn is one turn's delivery record.
type Turn struct {
	Session     string    `json:"session"`
	TurnID      string    `json:"turn_id"`     // the caller's client_request_id, or a generated "turn_<hex>"
	Fingerprint string    `json:"fingerprint"` // of the text + meta
	State       TurnState `json:"state"`
	RunID       string    `json:"run_id,omitempty"`
	QueueID     string    `json:"queue_id,omitempty"`
	Incarnation time.Time `json:"incarnation,omitzero"` // the agent incarnation it was dispatched to
	Error       string    `json:"error,omitempty"`
	Resolution  string    `json:"resolution,omitempty"`  // for reconciled uncertain turns: completed | not_run | retry
	Attempts    int       `json:"attempts,omitempty"`    // number of times Accept admitted it (1, or more after refusals)
	ResolvedBy  string    `json:"resolved_by,omitempty"` // who reconciled it
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// DefaultTurnRetention is the number of terminal turns kept per session when OpenTurns is given 0.
const DefaultTurnRetention = 256

type turnEntry struct {
	Turn
	seq  uint64 // first-seen order: tie-break for Open
	last uint64 // last-update order: retention and compaction output order
}

// Turns is the durable turn ledger. It is safe for concurrent use.
type Turns struct {
	mu         sync.Mutex
	j          *journal
	perSession int
	byKey      map[string]*turnEntry
	terminal   map[string]int // session -> number of terminal turns held
	seq        uint64
	now        func() time.Time
}

func turnKey(session, id string) string { return session + "\x00" + id }

// OpenTurns loads the turn ledger at path. perSession is how many terminal turns to retain per
// session on compaction (DefaultTurnRetention if <= 0); non-terminal turns are always kept.
func OpenTurns(path string, perSession int) (*Turns, error) {
	if perSession <= 0 {
		perSession = DefaultTurnRetention
	}
	t := &Turns{perSession: perSession, byKey: map[string]*turnEntry{}, terminal: map[string]int{}, now: time.Now}
	j, err := loadJournal(path, func(line []byte) {
		var tr Turn
		if json.Unmarshal(line, &tr) != nil || tr.Session == "" || tr.TurnID == "" || tr.State == "" {
			return
		}
		t.put(tr)
	})
	if err != nil {
		return nil, err
	}
	t.j = j
	if t.needsCompaction("") {
		if err := t.compactLocked(); err != nil {
			j.close()
			return nil, err
		}
	}
	return t, nil
}

// put installs tr as the latest state of its key. Caller holds mu (or is the loader).
func (t *Turns) put(tr Turn) {
	k := turnKey(tr.Session, tr.TurnID)
	t.seq++
	e, ok := t.byKey[k]
	if !ok {
		e = &turnEntry{seq: t.seq}
		t.byKey[k] = e
	} else if e.State.Terminal() {
		t.terminal[tr.Session]--
	}
	e.Turn, e.last = tr, t.seq
	if tr.State.Terminal() {
		t.terminal[tr.Session]++
	}
}

func (t *Turns) needsCompaction(session string) bool {
	if t.j.redundant(len(t.byKey)) {
		return true
	}
	if session != "" {
		return t.terminal[session] > 2*t.perSession
	}
	for _, n := range t.terminal {
		if n > 2*t.perSession {
			return true
		}
	}
	return false
}

// Accept records a new turn in state accepted, durably, before it is dispatched. If the turn id
// is already known for the session with the same fingerprint it returns (existing, true, nil) so
// the caller reports the existing turn's state instead of dispatching again; a different
// fingerprint returns ErrTurnConflict (which wraps ErrConflict). The exception is a refused turn
// (nothing ran): an equal-fingerprint Accept re-admits it, moving it back to accepted with its
// error cleared, CreatedAt kept and Attempts incremented, and returns (turn, false, nil).
func (t *Turns) Accept(session, turnID, fingerprint string) (Turn, bool, error) {
	if session == "" || turnID == "" || fingerprint == "" {
		return Turn{}, false, fmt.Errorf("%w: session, turn id and fingerprint are required", ErrInvalidArgument)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if e, ok := t.byKey[turnKey(session, turnID)]; ok {
		if e.Fingerprint != fingerprint {
			return Turn{}, false, fmt.Errorf("%w: session %q turn %q", ErrTurnConflict, session, turnID)
		}
		if e.State != TurnRefused {
			return e.Turn, true, nil
		}
		attempts := e.Attempts + 1
		tr, err := t.updateLocked(e, TurnAccepted, func(tr *Turn) { tr.Error = "" }, func(tr *Turn) { tr.Attempts = attempts })
		return tr, false, err
	}
	now := t.now().UTC()
	tr := Turn{Session: session, TurnID: turnID, Fingerprint: fingerprint, State: TurnAccepted, Attempts: 1, CreatedAt: now, UpdatedAt: now}
	if err := t.appendLocked(tr); err != nil {
		return Turn{}, false, err
	}
	return tr, false, nil
}

// Mark durably moves a turn to state to, after applying mut (may be nil) to set RunID, QueueID,
// Incarnation or Error. mut cannot change the key, fingerprint, state, attempts or timestamps.
// Allowed: accepted->queued|dispatched|failed|cancelled|refused;
// queued->dispatched|cancelled|failed|refused;
// dispatched->acknowledged|completed|failed|uncertain;
// acknowledged->completed|failed|cancelled|uncertain; and any non-terminal, non-uncertain state
// to itself. Leaving uncertain needs Reconcile.
func (t *Turns) Mark(session, turnID string, to TurnState, mut func(*Turn)) (Turn, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	e, ok := t.byKey[turnKey(session, turnID)]
	if !ok {
		return Turn{}, fmt.Errorf("%w: session %q turn %q", ErrNotFound, session, turnID)
	}
	from := e.State
	if !(from == to && !from.Terminal() && from != TurnUncertain) && !allowed(turnTransitions[from], to) {
		return Turn{}, fmt.Errorf("%w: turn %q %s -> %s", ErrInvalidTransition, turnID, from, to)
	}
	return t.updateLocked(e, to, mut)
}

// updateLocked applies the caller-supplied mut (whose writes to protected fields are undone),
// then the package-internal fix functions, sets the state and appends.
func (t *Turns) updateLocked(e *turnEntry, to TurnState, mut func(*Turn), fix ...func(*Turn)) (Turn, error) {
	tr := e.Turn
	if mut != nil {
		mut(&tr)
		tr.Session, tr.TurnID, tr.Fingerprint = e.Session, e.TurnID, e.Fingerprint
		tr.CreatedAt = e.CreatedAt
		tr.Attempts = e.Attempts
	}
	for _, f := range fix {
		f(&tr)
	}
	tr.State = to
	tr.UpdatedAt = t.now().UTC()
	if err := t.appendLocked(tr); err != nil {
		return Turn{}, err
	}
	return tr, nil
}

func (t *Turns) appendLocked(tr Turn) error {
	if err := t.j.append(tr); err != nil {
		return err
	}
	t.put(tr)
	if t.needsCompaction(tr.Session) {
		// Best effort: the entry is already durable; a failed compaction leaves a valid file.
		_ = t.compactLocked()
	}
	return nil
}

// Get returns the latest state of a turn. Terminal turns pruned by compaction are not found.
func (t *Turns) Get(session, turnID string) (Turn, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	e, ok := t.byKey[turnKey(session, turnID)]
	if !ok {
		return Turn{}, false
	}
	return e.Turn, true
}

// Open returns the session's non-terminal turns (including uncertain ones), oldest first.
func (t *Turns) Open(session string) []Turn {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.collect(func(e *turnEntry) bool { return e.Session == session && !e.State.Terminal() })
}

func (t *Turns) collect(keep func(*turnEntry) bool) []Turn {
	var es []*turnEntry
	for _, e := range t.byKey {
		if keep(e) {
			es = append(es, e)
		}
	}
	sort.Slice(es, func(i, j int) bool {
		if !es[i].CreatedAt.Equal(es[j].CreatedAt) {
			return es[i].CreatedAt.Before(es[j].CreatedAt)
		}
		return es[i].seq < es[j].seq
	})
	out := make([]Turn, 0, len(es))
	for _, e := range es {
		out = append(out, e.Turn)
	}
	return out
}

// MarkUncertain moves every dispatched or acknowledged turn of the session to uncertain, with
// reason as its error, and returns them oldest first. Use it when the runtime that held those
// turns was lost and whether they ran cannot be established. It stops at the first write error
// and returns the turns marked so far.
func (t *Turns) MarkUncertain(session string, reason string) []Turn {
	t.mu.Lock()
	defer t.mu.Unlock()
	cands := t.collect(func(e *turnEntry) bool {
		return e.Session == session && (e.State == TurnDispatched || e.State == TurnAcknowledged)
	})
	out := make([]Turn, 0, len(cands))
	for _, c := range cands {
		e, ok := t.byKey[turnKey(c.Session, c.TurnID)]
		if !ok { // pruned by a compaction triggered mid-loop; cannot happen for non-terminal turns
			continue
		}
		tr, err := t.updateLocked(e, TurnUncertain, func(tr *Turn) {
			if reason != "" {
				tr.Error = reason
			}
		})
		if err != nil {
			break
		}
		out = append(out, tr)
	}
	return out
}

// Reconcile resolves an uncertain turn. outcome "completed" -> completed; "not_run" -> failed;
// "retry" -> failed (the caller resubmits under a NEW turn id; this one stays resolved so a
// replay of the old id never dispatches twice). Resolution records the outcome and ResolvedBy the
// actor. Only uncertain turns can be reconciled (ErrInvalidTransition otherwise).
func (t *Turns) Reconcile(session, turnID, outcome, actor string) (Turn, error) {
	var to TurnState
	switch outcome {
	case ResolveCompleted:
		to = TurnCompleted
	case ResolveNotRun, ResolveRetry:
		to = TurnFailed
	default:
		return Turn{}, fmt.Errorf("%w: reconcile outcome %q (want completed, not_run or retry)", ErrInvalidArgument, outcome)
	}
	if actor == "" {
		return Turn{}, fmt.Errorf("%w: reconcile needs an actor", ErrInvalidArgument)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	e, ok := t.byKey[turnKey(session, turnID)]
	if !ok {
		return Turn{}, fmt.Errorf("%w: session %q turn %q", ErrNotFound, session, turnID)
	}
	if e.State != TurnUncertain {
		return Turn{}, fmt.Errorf("%w: turn %q is %s, not uncertain", ErrInvalidTransition, turnID, e.State)
	}
	return t.updateLocked(e, to, func(tr *Turn) {
		tr.Resolution, tr.ResolvedBy = outcome, actor
	})
}

// Compact rewrites the file to every non-terminal turn plus the most recently updated
// perSession terminal turns of each session, and drops the pruned turns from memory.
func (t *Turns) Compact() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.compactLocked()
}

func (t *Turns) compactLocked() error {
	bySess := map[string][]*turnEntry{}
	var keep []*turnEntry
	for _, e := range t.byKey {
		if e.State.Terminal() {
			bySess[e.Session] = append(bySess[e.Session], e)
		} else {
			keep = append(keep, e)
		}
	}
	var drop []*turnEntry
	for _, es := range bySess {
		sort.Slice(es, func(i, j int) bool { return es[i].last > es[j].last })
		if len(es) > t.perSession {
			drop = append(drop, es[t.perSession:]...)
			es = es[:t.perSession]
		}
		keep = append(keep, es...)
	}
	// Write in last-update order so retention order survives a reload; Open sorts by CreatedAt.
	sort.Slice(keep, func(i, j int) bool { return keep[i].last < keep[j].last })
	recs := make([]any, 0, len(keep))
	for _, e := range keep {
		recs = append(recs, e.Turn)
	}
	if err := t.j.rewrite(recs); err != nil {
		return err
	}
	for _, e := range drop {
		delete(t.byKey, turnKey(e.Session, e.TurnID))
		t.terminal[e.Session]--
	}
	for s, n := range t.terminal {
		if n <= 0 {
			delete(t.terminal, s)
		}
	}
	return nil
}

// Close releases the file. Further writes return ErrClosed.
func (t *Turns) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.j.close()
}

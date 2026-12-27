package ledger

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"
	"time"
)

// LaunchState is where a launch is in its life. A launch is reserved (and durable) before
// anything is spawned, so a retry after a crash finds the same session.
type LaunchState string

const (
	LaunchReserved LaunchState = "reserved" // fingerprint and session persisted, nothing spawned
	LaunchPrepared LaunchState = "prepared" // workspace ready, not started
	LaunchStarted  LaunchState = "started"
	LaunchFailed   LaunchState = "failed"
	LaunchClosed   LaunchState = "closed"
)

var launchTransitions = map[LaunchState][]LaunchState{
	LaunchReserved: {LaunchPrepared, LaunchStarted, LaunchFailed, LaunchClosed},
	LaunchPrepared: {LaunchStarted, LaunchFailed, LaunchClosed},
	LaunchStarted:  {LaunchFailed, LaunchClosed},
	LaunchFailed:   {LaunchClosed, LaunchStarted}, // failed -> started is an explicit retry start
	LaunchClosed:   nil,
}

// Launch is one idempotent launch: a (namespace, launch id) key bound to a session and the
// fingerprint of the request that created it.
type Launch struct {
	Namespace   string      `json:"namespace"` // caller namespace (principal id, or a configured local namespace)
	LaunchID    string      `json:"launch_id"`
	Fingerprint string      `json:"fingerprint,omitempty"` // "" for legacy entries
	Session     string      `json:"session"`
	Seat        string      `json:"seat,omitempty"`
	State       LaunchState `json:"state"`
	Error       string      `json:"error,omitempty"` // failure detail, no secrets
	CreatedAt   time.Time   `json:"created_at"`
	UpdatedAt   time.Time   `json:"updated_at"`
}

// launchLine decodes both the current format and the legacy launcher format
// {"principal","launch_id","session","seat","at"}.
type launchLine struct {
	Launch
	Principal string    `json:"principal"`
	At        time.Time `json:"at"`
}

// Launches is the durable launch ledger. It is safe for concurrent use.
type Launches struct {
	mu        sync.Mutex
	j         *journal
	byKey     map[string]*Launch
	bySession map[string]*Launch
	order     []string // keys in first-seen order, for stable compaction output
	now       func() time.Time
}

func launchKey(ns, id string) string { return ns + "\x00" + id }

// OpenLaunches loads the ledger at path (creating its directory 0700 if needed; the file itself
// is created 0600 on the first write). Legacy lines load as state "started" with Namespace set to
// the principal and an empty fingerprint. The file is compacted if it holds more than 4x as many
// lines as live launches.
// parseLaunchLine decodes one ledger line, current or legacy format; ok is false for a line that is
// not a launch.
func parseLaunchLine(line []byte) (Launch, bool) {
	var ll launchLine
	if json.Unmarshal(line, &ll) != nil {
		return Launch{}, false
	}
	e := ll.Launch
	if e.State == "" { // legacy format
		if ll.Principal == "" && e.Namespace == "" {
			return Launch{}, false
		}
		if e.Namespace == "" {
			e.Namespace = ll.Principal
		}
		e.State = LaunchStarted
		if e.CreatedAt.IsZero() {
			e.CreatedAt = ll.At
		}
		if e.UpdatedAt.IsZero() {
			e.UpdatedAt = ll.At
		}
	}
	if e.LaunchID == "" || e.Session == "" {
		return Launch{}, false
	}
	return e, true
}

// ReadLaunchOwners reads the launch ledger at path without opening it for writing (no repair,
// no compaction) and returns each launched session's namespace, the principal that launched it.
// A missing file is an empty ledger; a torn last line is ignored, as OpenLaunches ignores it.
func ReadLaunchOwners(path string) (map[string]string, error) {
	owners := map[string]string{}
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return owners, nil
	}
	if err != nil {
		return nil, err
	}
	if i := bytes.LastIndexByte(b, '\n'); i+1 != len(b) {
		b = b[:i+1]
	}
	for _, line := range bytes.Split(b, []byte("\n")) {
		if e, ok := parseLaunchLine(line); ok && e.Namespace != "" {
			owners[e.Session] = e.Namespace
		}
	}
	return owners, nil
}

func OpenLaunches(path string) (*Launches, error) {
	l := &Launches{byKey: map[string]*Launch{}, bySession: map[string]*Launch{}, now: time.Now}
	j, err := loadJournal(path, func(line []byte) {
		if e, ok := parseLaunchLine(line); ok {
			l.put(e)
		}
	})
	if err != nil {
		return nil, err
	}
	l.j = j
	if j.redundant(len(l.byKey)) {
		if err := l.compactLocked(); err != nil {
			j.close()
			return nil, err
		}
	}
	return l, nil
}

// put installs e as the latest state of its key. Caller holds mu (or is the loader).
func (l *Launches) put(e Launch) {
	k := launchKey(e.Namespace, e.LaunchID)
	old, ok := l.byKey[k]
	if !ok {
		l.order = append(l.order, k)
	} else if old.Session != e.Session && l.bySession[old.Session] == old {
		delete(l.bySession, old.Session)
	}
	p := &e
	l.byKey[k] = p
	l.bySession[e.Session] = p
}

// Reserve is atomic per (ns, launchID). If an entry exists with an equal fingerprint, or a legacy
// entry with an empty one, it returns (existing, true, nil) whatever its state, so a retry reads
// back the original session and outcome. A different fingerprint returns ErrConflict. Otherwise
// it durably appends a reserved entry for newSession() and returns (entry, false, nil).
// newSession is called at most once, under the ledger lock, and only when a new entry is made.
func (l *Launches) Reserve(ns, launchID, fingerprint, seat string, newSession func() string) (Launch, bool, error) {
	if ns == "" || launchID == "" || fingerprint == "" || newSession == nil {
		return Launch{}, false, fmt.Errorf("%w: namespace, launch_id, fingerprint and newSession are required", ErrInvalidArgument)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if e, ok := l.byKey[launchKey(ns, launchID)]; ok {
		if e.Fingerprint == "" || e.Fingerprint == fingerprint {
			return *e, true, nil
		}
		return Launch{}, false, fmt.Errorf("%w: namespace %q launch_id %q", ErrConflict, ns, launchID)
	}
	sess := newSession()
	if sess == "" {
		return Launch{}, false, fmt.Errorf("%w: newSession returned an empty id", ErrInvalidArgument)
	}
	if _, taken := l.bySession[sess]; taken {
		return Launch{}, false, fmt.Errorf("%w: session %q already belongs to another launch", ErrConflict, sess)
	}
	now := l.now().UTC()
	e := Launch{Namespace: ns, LaunchID: launchID, Fingerprint: fingerprint, Session: sess, Seat: seat,
		State: LaunchReserved, CreatedAt: now, UpdatedAt: now}
	if err := l.appendLocked(e); err != nil {
		return Launch{}, false, err
	}
	return e, false, nil
}

// Transition durably moves a launch to state to. Allowed: reserved->prepared|started|failed|closed,
// prepared->started|failed|closed, started->failed|closed, failed->closed, failed->started (an
// explicit retry start). errText, if non-empty, replaces the recorded error; a move to started
// clears it. Unknown keys return ErrNotFound; other moves return ErrInvalidTransition.
func (l *Launches) Transition(ns, launchID string, to LaunchState, errText string) (Launch, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	cur, ok := l.byKey[launchKey(ns, launchID)]
	if !ok {
		return Launch{}, fmt.Errorf("%w: launch %q/%q", ErrNotFound, ns, launchID)
	}
	if !allowed(launchTransitions[cur.State], to) {
		return Launch{}, fmt.Errorf("%w: launch %q/%q %s -> %s", ErrInvalidTransition, ns, launchID, cur.State, to)
	}
	e := *cur
	e.State = to
	switch {
	case errText != "":
		e.Error = errText
	case to == LaunchStarted:
		e.Error = ""
	}
	e.UpdatedAt = l.now().UTC()
	if err := l.appendLocked(e); err != nil {
		return Launch{}, err
	}
	return e, nil
}

func (l *Launches) appendLocked(e Launch) error {
	if err := l.j.append(e); err != nil {
		return err
	}
	l.put(e)
	if l.j.redundant(len(l.byKey)) {
		// Best effort: the entry is already durable; a failed compaction leaves a valid file.
		_ = l.compactLocked()
	}
	return nil
}

// Get returns the latest state of (ns, launchID).
func (l *Launches) Get(ns, launchID string) (Launch, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	e, ok := l.byKey[launchKey(ns, launchID)]
	if !ok {
		return Launch{}, false
	}
	return *e, true
}

// BySession returns the launch that owns session.
func (l *Launches) BySession(session string) (Launch, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	e, ok := l.bySession[session]
	if !ok {
		return Launch{}, false
	}
	return *e, true
}

// List returns every launch for which filter returns true (all of them if filter is nil), oldest
// first. filter is called under the ledger lock and must not call back into the ledger.
func (l *Launches) List(filter func(Launch) bool) []Launch {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := []Launch{}
	for _, k := range l.order {
		e := *l.byKey[k]
		if filter == nil || filter(e) {
			out = append(out, e)
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].CreatedAt.Before(out[j].CreatedAt) })
	return out
}

// Compact rewrites the file to the latest state of every launch (atomic rename).
func (l *Launches) Compact() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.compactLocked()
}

func (l *Launches) compactLocked() error {
	recs := make([]any, 0, len(l.order))
	for _, k := range l.order {
		recs = append(recs, *l.byKey[k])
	}
	return l.j.rewrite(recs)
}

// Close releases the file. Further writes return ErrClosed.
func (l *Launches) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.j.close()
}

func allowed[S comparable](set []S, to S) bool {
	for _, s := range set {
		if s == to {
			return true
		}
	}
	return false
}

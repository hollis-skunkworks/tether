package mailbox

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// maxSeen bounds the dedupe set; the oldest keys are dropped first (a message that old is long past
// any replay window of the alerts stream).
const maxSeen = 4096

// Store is one session's persisted pickup state: the alerts cursor, the dedupe set and the pending
// mail. It is one JSON file written atomically (0600).
type Store struct {
	path string

	saveMu sync.Mutex // one writer of the file at a time (listener and scheduler both save)
	mu     sync.Mutex
	data   storeData
}

type storeData struct {
	Cursor  string              `json:"cursor,omitempty"`
	Seen    map[string]seenMark `json:"seen,omitempty"`
	Pending map[string]pending  `json:"pending,omitempty"`
}

type seenMark struct {
	At     time.Time `json:"at"`
	Reason string    `json:"reason"` // pending, echo, other_session, already_<status>, picked_up_or_<status>
}

// OpenStore loads path (a missing file is an empty store).
func OpenStore(path string) (*Store, error) {
	s := &Store{path: path}
	b, err := os.ReadFile(path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return nil, err
	default:
		if err := json.Unmarshal(b, &s.data); err != nil {
			return nil, err
		}
	}
	if s.data.Seen == nil {
		s.data.Seen = map[string]seenMark{}
	}
	if s.data.Pending == nil {
		s.data.Pending = map[string]pending{}
	}
	return s, nil
}

// Save writes the store atomically.
func (s *Store) Save() error {
	s.saveMu.Lock()
	defer s.saveMu.Unlock()
	s.mu.Lock()
	b, err := json.Marshal(s.data)
	s.mu.Unlock()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(s.path), 0o700); err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}

func (s *Store) Cursor() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.data.Cursor
}

func (s *Store) SetCursor(c string) {
	if c == "" {
		return
	}
	s.mu.Lock()
	s.data.Cursor = c
	s.mu.Unlock()
}

func (s *Store) Seen(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.data.Seen[key]
	return ok
}

// SeenReason is why key was marked ("" when not seen).
func (s *Store) SeenReason(key string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.data.Seen[key].Reason
}

func (s *Store) MarkSeen(key, reason string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data.Seen[key] = seenMark{At: time.Now().UTC(), Reason: reason}
	if len(s.data.Seen) > maxSeen {
		type kv struct {
			k  string
			at time.Time
		}
		all := make([]kv, 0, len(s.data.Seen))
		for k, v := range s.data.Seen {
			all = append(all, kv{k, v.At})
		}
		sort.Slice(all, func(i, j int) bool { return all[i].at.Before(all[j].at) })
		for _, e := range all[:len(all)-maxSeen] {
			delete(s.data.Seen, e.k)
		}
	}
}

func (s *Store) Add(p pending) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.data.Pending[p.ID]; !ok {
		s.data.Pending[p.ID] = p
	}
}

// Remove drops a pending message (picked up, cancelled, expired).
func (s *Store) Remove(id, why string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.data.Pending, id)
	for k, v := range s.data.Seen {
		if len(k) > len(id) && k[:len(id)+1] == id+"|" {
			v.Reason = why
			s.data.Seen[k] = v
		}
	}
}

func (s *Store) Woke(id string, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p, ok := s.data.Pending[id]; ok {
		p.Woken = at
		p.Wakes++
		s.data.Pending[id] = p
	}
}

// Checked records when a woken message was last reread.
func (s *Store) Checked(id string, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p, ok := s.data.Pending[id]; ok {
		p.Checked = at
		s.data.Pending[id] = p
	}
}

func (s *Store) Pending() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.data.Pending)
}

// PendingIDs are the ids of mail still waiting for pickup, oldest first (for takeover accounting).
func (s *Store) PendingIDs() []string {
	ps := s.List()
	out := make([]string, 0, len(ps))
	for _, p := range ps {
		out = append(out, p.ID)
	}
	return out
}

// List is the pending mail, oldest first.
func (s *Store) List() []pending {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]pending, 0, len(s.data.Pending))
	for _, p := range s.data.Pending {
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Seen.Equal(out[j].Seen) {
			return out[i].ID < out[j].ID
		}
		return out[i].Seen.Before(out[j].Seen)
	})
	return out
}

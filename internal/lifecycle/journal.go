package lifecycle

import (
	"context"
	"sync"
	"time"
)

// Entry is one journaled event with its sequence number.
type Entry struct {
	Seq uint64 `json:"seq"`
	// RecordedAt is when the journal stored the event (DurableJournal only; zero in memory).
	RecordedAt time.Time `json:"recorded_at,omitzero"`
	Event
}

// Journal is a bounded in-memory subscriber that keeps the last events for pull readers (the
// launch API's GET /events). It is not durable: a host restart empties it, and a reader that
// needs more owns its own copy. Seq restarts at 1 then, so readers also see Epoch.
type Journal struct {
	mu    sync.Mutex
	seq   uint64
	max   int
	ring  []Entry
	epoch string
}

// NewJournal keeps the last max events (default 1000). epoch names this process run.
func NewJournal(max int, epoch string) *Journal {
	if max <= 0 {
		max = 1000
	}
	return &Journal{max: max, epoch: epoch}
}

// Epoch identifies the process run whose sequence numbers these are.
func (j *Journal) Epoch() string { return j.epoch }

// Handle appends the event.
func (j *Journal) Handle(_ context.Context, e Event) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.seq++
	j.ring = append(j.ring, Entry{Seq: j.seq, Event: e})
	if len(j.ring) > j.max {
		j.ring = j.ring[len(j.ring)-j.max:]
	}
	return nil
}

// Since returns up to limit entries with Seq > after for which keep is true (nil: all), the
// last examined sequence number (pass it as after next time), and whether the ring no longer
// holds everything after `after` (the reader missed events).
func (j *Journal) Since(after uint64, limit int, keep func(Event) bool) (out []Entry, last uint64, missed bool) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	last = after
	if len(j.ring) > 0 && j.ring[0].Seq > after+1 {
		missed = true
	}
	for _, en := range j.ring {
		if en.Seq <= after {
			continue
		}
		last = en.Seq
		if keep == nil || keep(en.Event) {
			out = append(out, en)
			if len(out) >= limit {
				break
			}
		}
	}
	return out, last, missed
}

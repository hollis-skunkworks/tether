package lifecycle

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Reader is what a pull reader (the launch API's GET /events, the Shared Events relay) needs
// from a journal. Both the in-memory Journal and the DurableJournal satisfy it.
//
// Since returns up to limit entries with Seq > after for which keep is true (nil: all), the
// last examined sequence number (pass it as after next time) and missed, true when entries
// after `after` are no longer retained (after+1 < Oldest). Epoch names the sequence space: a
// reader that sees a new epoch starts again from 0. HighWater is the last assigned seq and
// Oldest the oldest retained one (0 when nothing is retained).
type Reader interface {
	Since(after uint64, limit int, keep func(Event) bool) (out []Entry, last uint64, missed bool)
	Epoch() string
	HighWater() uint64
	Oldest() uint64
}

var (
	_ Reader     = (*Journal)(nil)
	_ Reader     = (*DurableJournal)(nil)
	_ Subscriber = (*DurableJournal)(nil)
)

// HighWater is the last assigned sequence number (0 before the first event).
func (j *Journal) HighWater() uint64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.seq
}

// Oldest is the oldest sequence number still in the ring (0 when empty).
func (j *Journal) Oldest() uint64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	if len(j.ring) == 0 {
		return 0
	}
	return j.ring[0].Seq
}

// ErrJournalClosed is returned by Handle after Close.
var ErrJournalClosed = errors.New("lifecycle: durable journal is closed")

// DurableOptions tune a DurableJournal. Zero values give the defaults.
type DurableOptions struct {
	// MaxEntries is how many entries are retained before whole old segments are dropped
	// (default 50000).
	MaxEntries int
	// MaxBytes is how many bytes of segments are retained before whole old segments are
	// dropped (default 64 MiB).
	MaxBytes int64
	// NoSync skips the fsync after each append. The default (false) fsyncs every append, so
	// an event Handle accepted survives a host or machine crash.
	NoSync bool
	// Log receives repair and compaction notes (default slog.Default()).
	Log *slog.Logger

	cacheEntries int // tests: entries kept in memory for Since (default min(MaxEntries, 4096))
}

// DurableJournal is the lifecycle journal on disk: a Subscriber that appends every event to
// append-only JSONL segments under one directory, and a Reader for pull readers.
//
// Layout of dir (0700): "epoch" (0600) names the sequence space and is generated once; it
// changes only when the log was reset or lost. "seg-<first seq, 20 digits>.jsonl" (0600)
// hold one Entry per line, seq strictly increasing by one across segments. The last segment
// is the active one; it may be empty, and then its name is the next seq to assign.
//
// Seq continues across restarts. A torn last line (a crash mid-append) is truncated on open;
// any other damage fails OpenDurable. When more than MaxEntries entries or MaxBytes bytes are
// retained, whole oldest segments (never the active one) are dropped and Oldest advances. A
// reader whose cursor is older than Oldest is told it missed events.
//
// Handle does local disk I/O only: no network, so nothing remote can block it. Event carries
// identifiers and status facts, never a credential; keep it that way, since it is stored as is.
type DurableJournal struct {
	mu      sync.Mutex
	dir     string
	opt     DurableOptions
	log     *slog.Logger
	epoch   string
	segs    []*segment // oldest first; the last is the active one
	f       *os.File   // the active segment, nil after Close
	hw      uint64
	entries int
	bytes   int64
	cache   []Entry // the newest entries, ascending, never older than Oldest
	segMaxN int
	segMaxB int64
	now     func() time.Time
}

type segment struct {
	first uint64 // from the file name: the seq of its first entry
	last  uint64 // 0 while empty
	count int
	bytes int64
	path  string
}

const (
	segPrefix = "seg-"
	segSuffix = ".jsonl"
	epochFile = "epoch"
)

func segName(first uint64) string { return fmt.Sprintf("%s%020d%s", segPrefix, first, segSuffix) }

// OpenDurable opens (or creates) the journal in dir.
func OpenDurable(dir string, opts DurableOptions) (*DurableJournal, error) {
	if opts.MaxEntries <= 0 {
		opts.MaxEntries = 50000
	}
	if opts.MaxBytes <= 0 {
		opts.MaxBytes = 64 << 20
	}
	if opts.cacheEntries <= 0 {
		opts.cacheEntries = min(opts.MaxEntries, 4096)
	}
	if opts.Log == nil {
		opts.Log = slog.Default()
	}
	j := &DurableJournal{dir: dir, opt: opts, log: opts.Log, now: time.Now,
		segMaxN: max(1, (opts.MaxEntries+7)/8), segMaxB: max(4096, opts.MaxBytes/8)}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("lifecycle journal: %w", err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		return nil, fmt.Errorf("lifecycle journal: %w", err)
	}
	names, err := filepath.Glob(filepath.Join(dir, segPrefix+"*"+segSuffix))
	if err != nil {
		return nil, fmt.Errorf("lifecycle journal: %w", err)
	}
	for _, p := range names {
		n := strings.TrimSuffix(strings.TrimPrefix(filepath.Base(p), segPrefix), segSuffix)
		first, err := strconv.ParseUint(n, 10, 64)
		if err != nil || first == 0 {
			return nil, fmt.Errorf("lifecycle journal: unexpected segment name %s", p)
		}
		j.segs = append(j.segs, &segment{first: first, path: p})
	}
	slices.SortFunc(j.segs, func(a, b *segment) int { return compareU64(a.first, b.first) })

	epoch, err := os.ReadFile(filepath.Join(dir, epochFile))
	switch {
	case err == nil && strings.TrimSpace(string(epoch)) != "":
		j.epoch = strings.TrimSpace(string(epoch))
	case err != nil && !errors.Is(err, fs.ErrNotExist):
		return nil, fmt.Errorf("lifecycle journal: %w", err)
	}

	for i, s := range j.segs {
		if err := j.load(s, i == len(j.segs)-1); err != nil {
			return nil, err
		}
	}
	// continuity: every segment starts where the one before it ended
	for i := 1; i < len(j.segs); i++ {
		prev, s := j.segs[i-1], j.segs[i]
		if prev.count == 0 {
			return nil, fmt.Errorf("lifecycle journal: empty segment %s before %s", prev.path, s.path)
		}
		if s.first != prev.last+1 {
			return nil, fmt.Errorf("lifecycle journal: %s does not follow %s (seq %d)", s.path, prev.path, prev.last)
		}
	}

	switch {
	case len(j.segs) == 0:
		if j.epoch != "" {
			j.log.Warn("lifecycle journal: segments are gone; starting a new epoch at seq 1", "dir", dir, "old_epoch", j.epoch)
		}
		j.epoch = ""
		if err := j.newSegment(1); err != nil {
			return nil, err
		}
	case j.epoch == "":
		j.log.Warn("lifecycle journal: epoch file missing; the log keeps its seqs under a new epoch", "dir", dir)
	}
	if j.epoch == "" {
		if err := j.writeEpoch(); err != nil {
			return nil, err
		}
	}
	act := j.segs[len(j.segs)-1]
	if act.count > 0 {
		j.hw = act.last
	} else {
		j.hw = act.first - 1
	}
	if j.f == nil {
		f, err := os.OpenFile(act.path, os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			return nil, fmt.Errorf("lifecycle journal: %w", err)
		}
		j.f = f
	}
	j.compactLocked()
	return j, nil
}

// load reads one segment's entries into the totals and the cache. A torn tail of the active
// segment is truncated.
func (j *DurableJournal) load(s *segment, active bool) error {
	raw, err := os.ReadFile(s.path)
	if err != nil {
		return fmt.Errorf("lifecycle journal: %w", err)
	}
	if err := os.Chmod(s.path, 0o600); err != nil {
		return fmt.Errorf("lifecycle journal: %w", err)
	}
	off := 0
	next := s.first
	for off < len(raw) {
		nl := bytes.IndexByte(raw[off:], '\n')
		var en Entry
		ok := nl >= 0 && json.Unmarshal(raw[off:off+nl], &en) == nil && en.Seq != 0
		if !ok {
			if active && !validLineAfter(raw, off) {
				j.log.Warn("lifecycle journal: truncating a torn last line", "segment", s.path, "offset", off, "dropped_bytes", len(raw)-off)
				if err := os.Truncate(s.path, int64(off)); err != nil {
					return fmt.Errorf("lifecycle journal: truncate torn tail: %w", err)
				}
				break
			}
			return fmt.Errorf("lifecycle journal: %s: unreadable entry at offset %d", s.path, off)
		}
		if en.Seq != next {
			return fmt.Errorf("lifecycle journal: %s: seq %d where %d was expected", s.path, en.Seq, next)
		}
		next++
		s.last = en.Seq
		s.count++
		s.bytes += int64(nl + 1)
		off += nl + 1
		j.remember(en)
	}
	j.entries += s.count
	j.bytes += s.bytes
	return nil
}

// validLineAfter reports whether a complete, decodable entry follows the line at off.
func validLineAfter(raw []byte, off int) bool {
	nl := bytes.IndexByte(raw[off:], '\n')
	if nl < 0 {
		return false
	}
	for rest := raw[off+nl+1:]; len(rest) > 0; {
		n := bytes.IndexByte(rest, '\n')
		if n < 0 {
			return false
		}
		var en Entry
		if json.Unmarshal(rest[:n], &en) == nil && en.Seq != 0 {
			return true
		}
		rest = rest[n+1:]
	}
	return false
}

func (j *DurableJournal) remember(en Entry) {
	j.cache = append(j.cache, en)
	if len(j.cache) > j.opt.cacheEntries {
		j.cache = slices.Clone(j.cache[len(j.cache)-j.opt.cacheEntries:])
	}
}

func (j *DurableJournal) writeEpoch() error {
	var b [8]byte
	_, _ = rand.Read(b[:])
	j.epoch = strconv.FormatInt(time.Now().UnixNano(), 36) + "-" + hex.EncodeToString(b[:])
	p := filepath.Join(j.dir, epochFile)
	tmp := p + ".tmp"
	if err := writeFileSync(tmp, []byte(j.epoch+"\n")); err != nil {
		return fmt.Errorf("lifecycle journal: write epoch: %w", err)
	}
	if err := os.Rename(tmp, p); err != nil {
		return fmt.Errorf("lifecycle journal: write epoch: %w", err)
	}
	return syncDir(j.dir)
}

func writeFileSync(p string, b []byte) error {
	f, err := os.OpenFile(p, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// newSegment creates and activates an empty segment whose first entry will be first.
func (j *DurableJournal) newSegment(first uint64) error {
	p := filepath.Join(j.dir, segName(first))
	f, err := os.OpenFile(p, os.O_WRONLY|os.O_CREATE|os.O_EXCL|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("lifecycle journal: new segment: %w", err)
	}
	if !j.opt.NoSync {
		if err := syncDir(j.dir); err != nil {
			f.Close()
			_ = os.Remove(p)
			return fmt.Errorf("lifecycle journal: new segment: %w", err)
		}
	}
	if j.f != nil {
		_ = j.f.Close()
	}
	j.f = f
	j.segs = append(j.segs, &segment{first: first, path: p})
	return nil
}

// Epoch names this journal's sequence space. It is stable across restarts; it changes only
// when the log was reset or lost (the seqs then restart).
func (j *DurableJournal) Epoch() string {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.epoch
}

// HighWater is the last assigned seq (0 before the first event).
func (j *DurableJournal) HighWater() uint64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.hw
}

// Oldest is the oldest retained seq (0 when nothing is retained).
func (j *DurableJournal) Oldest() uint64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.oldestLocked()
}

func (j *DurableJournal) oldestLocked() uint64 {
	for _, s := range j.segs {
		if s.count > 0 {
			return s.first
		}
	}
	return 0
}

// floorLocked is the first seq a reader can still get: Oldest, or HighWater+1 when nothing is
// retained.
func (j *DurableJournal) floorLocked() uint64 {
	if o := j.oldestLocked(); o != 0 {
		return o
	}
	return j.hw + 1
}

// Handle appends the event durably (fsynced unless NoSync) and assigns it the next seq. On an
// error nothing is recorded and the seq is not used, so the Bus's retry is safe.
func (j *DurableJournal) Handle(_ context.Context, e Event) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.f == nil {
		return ErrJournalClosed
	}
	e.Context = maps.Clone(e.Context)
	en := Entry{Seq: j.hw + 1, RecordedAt: j.now().UTC(), Event: e}
	line, err := json.Marshal(en)
	if err != nil {
		return fmt.Errorf("lifecycle journal: encode: %w", err)
	}
	line = append(line, '\n')
	act := j.segs[len(j.segs)-1]
	if act.count > 0 && (act.count >= j.segMaxN || act.bytes+int64(len(line)) > j.segMaxB) {
		if err := j.newSegment(en.Seq); err != nil {
			return err
		}
		act = j.segs[len(j.segs)-1]
	}
	if _, err := j.f.Write(line); err != nil {
		_ = j.f.Truncate(act.bytes)
		return fmt.Errorf("lifecycle journal: append: %w", err)
	}
	if !j.opt.NoSync {
		if err := j.f.Sync(); err != nil {
			_ = j.f.Truncate(act.bytes)
			return fmt.Errorf("lifecycle journal: sync: %w", err)
		}
	}
	j.hw = en.Seq
	act.last = en.Seq
	act.count++
	act.bytes += int64(len(line))
	j.entries++
	j.bytes += int64(len(line))
	j.remember(en)
	j.compactLocked()
	return nil
}

// compactLocked drops whole oldest segments, never the active one, while the journal holds
// more than MaxEntries entries or MaxBytes bytes.
func (j *DurableJournal) compactLocked() {
	dropped := 0
	for len(j.segs) > 1 && (j.entries > j.opt.MaxEntries || j.bytes > j.opt.MaxBytes) {
		s := j.segs[0]
		if err := os.Remove(s.path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			j.log.Error("lifecycle journal: compaction could not remove a segment", "segment", s.path, "err", err)
			break
		}
		j.segs = j.segs[1:]
		j.entries -= s.count
		j.bytes -= s.bytes
		dropped++
	}
	if dropped == 0 {
		return
	}
	if !j.opt.NoSync {
		_ = syncDir(j.dir)
	}
	floor := j.floorLocked()
	i := 0
	for i < len(j.cache) && j.cache[i].Seq < floor {
		i++
	}
	if i > 0 {
		j.cache = slices.Clone(j.cache[i:])
	}
}

// Since has the Journal.Since contract: up to limit (1..500, default 100) entries with
// Seq > after that keep accepts, the last examined seq, and missed when after+1 < Oldest
// (or, with nothing retained, when after < HighWater; last is then HighWater). Recent entries
// come from memory; older ones are read from the segments without holding up Handle.
func (j *DurableJournal) Since(after uint64, limit int, keep func(Event) bool) (out []Entry, last uint64, missed bool) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	for range 3 {
		var segs []segment
		var hw uint64
		var done, ok bool
		out, last, missed, segs, hw, done = j.sinceCached(after, limit, keep)
		if done {
			return out, last, missed
		}
		out, last, ok = readSegments(segs, after, hw, limit, keep)
		if ok {
			return out, last, missed
		}
		// a segment was compacted away while we read: look again
	}
	j.mu.Lock()
	floor := j.floorLocked()
	j.mu.Unlock()
	return nil, max(after, floor-1), true
}

// sinceCached answers from memory when it can; otherwise it returns a snapshot of the
// segments to read.
func (j *DurableJournal) sinceCached(after uint64, limit int, keep func(Event) bool) (out []Entry, last uint64, missed bool, segs []segment, hw uint64, done bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	last = after
	missed = after+1 < j.floorLocked()
	if missed && j.oldestLocked() == 0 {
		// nothing retained: everything up to HighWater is gone, so the reader moves past it
		return nil, j.hw, true, nil, 0, true
	}
	if after >= j.hw {
		return nil, after, missed, nil, 0, true
	}
	if len(j.cache) > 0 && max(after+1, j.floorLocked()) >= j.cache[0].Seq {
		for _, en := range j.cache {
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
		return out, last, missed, nil, 0, true
	}
	for _, s := range j.segs {
		if s.count > 0 && s.last > after {
			segs = append(segs, *s)
		}
	}
	return nil, after, missed, segs, j.hw, false
}

// readSegments scans segment files for entries in (after, hw]. ok is false when a file is gone.
func readSegments(segs []segment, after, hw uint64, limit int, keep func(Event) bool) (out []Entry, last uint64, ok bool) {
	last = after
	for _, s := range segs {
		raw, err := os.ReadFile(s.path)
		if err != nil {
			return nil, after, false
		}
		for len(raw) > 0 {
			nl := bytes.IndexByte(raw, '\n')
			if nl < 0 {
				break // a line being appended right now
			}
			line := raw[:nl]
			raw = raw[nl+1:]
			var en Entry
			if json.Unmarshal(line, &en) != nil || en.Seq <= after {
				continue
			}
			if en.Seq > hw {
				return out, last, true
			}
			last = en.Seq
			if keep == nil || keep(en.Event) {
				out = append(out, en)
				if len(out) >= limit {
					return out, last, true
				}
			}
		}
	}
	return out, last, true
}

// Close syncs and closes the active segment. Handle fails afterwards; Since keeps working.
func (j *DurableJournal) Close() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.f == nil {
		return nil
	}
	err := j.f.Sync()
	if cerr := j.f.Close(); err == nil {
		err = cerr
	}
	j.f = nil
	return err
}

func compareU64(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

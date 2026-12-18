// Package ledger holds Tether's write-ahead records: the launch ledger, which makes a launch
// retry return the original session and its current outcome, and the turn ledger, which records
// each turn's id and delivery state before it is dispatched so a lost response or a crash is
// surfaced as "uncertain" instead of being replayed blindly.
//
// Both ledgers are JSONL files of full-record snapshots: every change appends the record's new
// state and fsyncs it before the call returns, and the latest line for a key wins on load. A torn
// trailing line (a crash mid-append) is ignored and truncated away on open. Compaction rewrites a
// file to its live records through a temp file and an atomic rename.
package ledger

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// Sentinel errors. Every error returned by this package that callers may want to map to a
// status code wraps one of these; test with errors.Is.
var (
	// ErrConflict: a launch or turn key was reused with a different fingerprint (HTTP 409).
	ErrConflict = errors.New("launch_id reused with different input")
	// ErrTurnConflict wraps ErrConflict with a turn-specific message.
	ErrTurnConflict = fmt.Errorf("turn id reused with different input: %w", ErrConflict)
	// ErrNotFound: no record for the key (HTTP 404).
	ErrNotFound = errors.New("ledger: not found")
	// ErrInvalidTransition: the requested state change is not allowed from the current state (HTTP 409).
	ErrInvalidTransition = errors.New("ledger: invalid state transition")
	// ErrInvalidArgument: a required field is empty or a value is not recognised (HTTP 400).
	ErrInvalidArgument = errors.New("ledger: invalid argument")
	// ErrClosed: the ledger was closed.
	ErrClosed = errors.New("ledger: closed")
)

// compactSlack is the minimum number of redundant lines before an automatic compaction, so a
// small ledger is not rewritten on every change.
const compactSlack = 64

// journal is an append-only JSONL file with an fsync per append. It is not safe for concurrent
// use; the owning ledger serializes access.
type journal struct {
	path   string
	f      *os.File // nil until the first append when the file did not exist
	size   int64
	lines  int // complete lines currently in the file
	closed bool
}

// loadJournal reads path (if it exists), calling each for every complete, non-empty line in order.
// A trailing fragment without a newline is a torn write: it is skipped and truncated away. Lines
// that each rejects are skipped (they still count towards the file's redundancy).
func loadJournal(path string, each func(line []byte)) (*journal, error) {
	if path == "" {
		return nil, fmt.Errorf("%w: empty path", ErrInvalidArgument)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	j := &journal{path: path}
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return j, nil
	}
	if err != nil {
		return nil, err
	}
	good := len(b)
	if i := bytes.LastIndexByte(b, '\n'); i+1 != len(b) {
		good = i + 1 // i == -1 -> 0: the whole file is one torn line
	}
	for rest := b[:good]; len(rest) > 0; {
		i := bytes.IndexByte(rest, '\n')
		line := rest[:i]
		rest = rest[i+1:]
		j.lines++
		if len(bytes.TrimSpace(line)) > 0 {
			each(line)
		}
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	if good != len(b) {
		if err := errors.Join(f.Truncate(int64(good)), f.Sync()); err != nil {
			f.Close()
			return nil, fmt.Errorf("ledger: truncate torn tail of %s: %w", path, err)
		}
	}
	j.f, j.size = f, int64(good)
	return j, nil
}

// append writes v as one line and fsyncs it. If the file did not exist it is created (0600) and
// its directory fsynced so the new entry survives a crash. A failed write is rolled back so a
// partial line never precedes the next append.
func (j *journal) append(v any) error {
	if j.closed {
		return ErrClosed
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if j.f == nil {
		f, err := os.OpenFile(j.path, os.O_WRONLY|os.O_APPEND|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return err
		}
		if err := syncDir(filepath.Dir(j.path)); err != nil {
			f.Close()
			return err
		}
		j.f, j.size, j.lines = f, 0, 0
	}
	raw = append(raw, '\n')
	if n, err := j.f.Write(raw); err != nil {
		if n > 0 {
			_ = j.f.Truncate(j.size)
		}
		return err
	}
	if err := j.f.Sync(); err != nil {
		// The bytes may or may not be durable; drop them so memory and disk agree.
		_ = j.f.Truncate(j.size)
		return err
	}
	j.size += int64(len(raw))
	j.lines++
	return nil
}

// rewrite replaces the file with recs, one per line, via an fsynced temp file and a rename.
func (j *journal) rewrite(recs []any) error {
	if j.closed {
		return ErrClosed
	}
	var buf bytes.Buffer
	for _, r := range recs {
		raw, err := json.Marshal(r)
		if err != nil {
			return err
		}
		buf.Write(raw)
		buf.WriteByte('\n')
	}
	tmp := j.path + ".compact.tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(buf.Bytes())
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, j.path); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := syncDir(filepath.Dir(j.path)); err != nil {
		return err
	}
	nf, err := os.OpenFile(j.path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	if j.f != nil {
		j.f.Close()
	}
	j.f, j.size, j.lines = nf, int64(buf.Len()), len(recs)
	return nil
}

func (j *journal) close() error {
	if j.closed {
		return nil
	}
	j.closed = true
	if j.f == nil {
		return nil
	}
	return j.f.Close()
}

// redundant reports whether the file holds more than 4x the live record count (plus slack).
func (j *journal) redundant(live int) bool {
	return j.lines > 4*live && j.lines-live > compactSlack
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

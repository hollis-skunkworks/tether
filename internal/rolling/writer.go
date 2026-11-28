// Package rolling bounds diagnostic logs at the process that owns the writer.
package rolling

import (
	"fmt"
	"os"
	"sync"
)

const DefaultMaxBytes int64 = 10 << 20
const DefaultBackups = 3

// Writer opens the current path for each write, so no descriptor keeps an old
// log alive. A negative MaxBytes disables rotation; zero uses the default.
type Writer struct {
	Path     string
	MaxBytes int64
	Backups  int
	mu       sync.Mutex
}

func (w *Writer) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	limit, backups := w.MaxBytes, w.Backups
	if limit == 0 {
		limit = DefaultMaxBytes
	}
	if backups == 0 {
		backups = DefaultBackups
	}
	written := 0
	for len(p) > 0 {
		f, err := os.OpenFile(w.Path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			return written, err
		}
		st, err := f.Stat()
		if err != nil {
			_ = f.Close()
			return written, err
		}
		if limit > 0 && st.Size() >= limit {
			_ = f.Close()
			if err := w.rotate(backups); err != nil {
				return written, err
			}
			continue
		}
		n := len(p)
		if limit > 0 && int64(n) > limit-st.Size() {
			n = int(limit - st.Size())
		}
		m, err := f.Write(p[:n])
		closeErr := f.Close()
		written += m
		if err != nil {
			return written, err
		}
		if closeErr != nil {
			return written, closeErr
		}
		p = p[m:]
	}
	return written, nil
}

func (w *Writer) rotate(backups int) error {
	if backups < 1 {
		return os.Truncate(w.Path, 0)
	}
	for i := backups - 1; i >= 1; i-- {
		err := os.Rename(fmt.Sprintf("%s.%d", w.Path, i), fmt.Sprintf("%s.%d", w.Path, i+1))
		if err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return os.Rename(w.Path, w.Path+".1")
}

package host

import (
	"compress/gzip"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// compressTelemetry keeps usage history, publishing each archive atomically
// before removing its source. Readers share telMu so a day is read only once.
func (h *Host) compressTelemetry(now time.Time) error {
	if h.cfg.TelemetryCompressAfter < 0 {
		return nil
	}
	h.telMu.Lock()
	defer h.telMu.Unlock()
	files, err := filepath.Glob(filepath.Join(h.cfg.Root, "telemetry", "*.jsonl"))
	if err != nil {
		return err
	}
	for _, path := range files {
		day, err := time.Parse("2006-01-02", strings.TrimSuffix(filepath.Base(path), ".jsonl"))
		if err != nil || !day.Add(24*time.Hour).Before(now.UTC().Add(-h.cfg.TelemetryCompressAfter)) {
			continue
		}
		if err := compressFile(path); err != nil {
			return err
		}
	}
	return nil
}

func compressFile(path string) error {
	src, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = src.Close() }()
	dst, err := os.CreateTemp(filepath.Dir(path), ".telemetry-*.tmp")
	if err != nil {
		return err
	}
	defer func() { _ = dst.Close(); _ = os.Remove(dst.Name()) }()
	zw := gzip.NewWriter(dst)
	if _, err := io.Copy(zw, src); err != nil {
		_ = zw.Close()
		return err
	}
	if err := zw.Close(); err != nil {
		return err
	}
	if err := dst.Sync(); err != nil {
		return err
	}
	if err := dst.Close(); err != nil {
		return err
	}
	if err := os.Rename(dst.Name(), path+".gz"); err != nil {
		return err
	}
	return os.Remove(path)
}

// telemetryFiles prefers the source if both names exist after an interrupted
// compression. A later pass replaces the archive from that complete source.
func (h *Host) telemetryFiles() ([]string, error) {
	entries, err := os.ReadDir(filepath.Join(h.cfg.Root, "telemetry"))
	if err != nil {
		return nil, err
	}
	sources := map[string]bool{}
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".jsonl") {
			sources[e.Name()] = true
		}
	}
	var paths []string
	for _, e := range entries {
		n := e.Name()
		if e.IsDir() {
			continue
		}
		if sources[n] || (strings.HasSuffix(n, ".jsonl.gz") && !sources[strings.TrimSuffix(n, ".gz")]) {
			paths = append(paths, filepath.Join(h.cfg.Root, "telemetry", n))
		}
	}
	return paths, nil
}

type telemetryReader struct {
	io.Reader
	close func() error
}

func (r telemetryReader) Close() error { return r.close() }
func openTelemetry(path string) (io.ReadCloser, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	if !strings.HasSuffix(path, ".gz") {
		return f, nil
	}
	z, err := gzip.NewReader(f)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return telemetryReader{Reader: z, close: func() error { return errors.Join(z.Close(), f.Close()) }}, nil
}

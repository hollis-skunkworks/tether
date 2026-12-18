// Package eventsrelay forwards Tether lifecycle facts from the local journal to Shared Events.
//
// A Relay is a queued publisher: its own goroutine reads the journal (a lifecycle.Reader such as
// the DurableJournal) by cursor and POSTs runtimeevents v1.1 envelopes to Shared Events
// POST /v1/events, up to 100 per request. The journal is the queue. Nothing waits on the relay:
// the journal's Handle does local disk I/O only, so an Events outage cannot block local
// control; the relay just falls behind and catches up.
//
// Delivery is at-least-once. Event ids are derived from (host, journal epoch, seq) (EventID),
// so a retry, or a resend after a crash before the cursor was saved, carries the same id and
// the service answers "duplicate". The cursor (journal epoch and last relayed seq) is written
// to StateFile only after a 200. 429 (Retry-After honoured), 401, 403, 5xx and network errors
// are retried with backoff capped at 60s. A "rejected" result is logged and skipped, never
// retried; so is a single event the service refuses with a 400 or 413 (a larger batch is split
// first). When the journal no longer holds events after the cursor (it compacted them during
// a long outage), the relay records a gap in its status and goes on; it never invents events.
//
// # Kind mapping
//
// The catalog (shared-services 4dfc0fa, events/internal/contract/data) has no one-to-one
// session.opened/started/exited/... kinds. App "tether" may publish "session.*", and the
// closest catalog kinds are:
//
//	lifecycle kind          catalog kind            payload to / notes
//	session.opened          session.state_changed   to "opened"
//	session.started         session.state_changed   to "running"
//	session.reattached      session.state_changed   to "running", reason "reattached"
//	session.exited          session.state_changed   to "exited", reason exit|crash|stop|kill|expired|supervisor
//	session.closed          session.state_changed   to "closed"
//	session.detached        session.state_changed   to "detached"
//	session.checkpoint      session.compacted       reason compaction (or none); payload source "compact"
//	session.checkpoint      session.state_changed   any other reason: to "checkpoint"
//	(a future kind)         session.state_changed   to the kind without "session."
//
// state_changed@1 needs entity, to and trigger: entity is {type "session", id}, trigger.kind is
// "human" for the owner, "agent" for a clean agent exit, else "system" (ref: the acting
// principal when there is one). "from" is not sent: the journal does not know the prior
// state. Both payloads add "lifecycle" (the Tether kind), seat, launch_id, incarnation,
// exit_code, signal, last_status and journal {host, epoch, seq}.
//
// Envelope: session_id is the Tether session, subject "msg://session/tether/<session>",
// source.channel "lifecycle", sequence the journal seq, class.visibility "environment".
// Scope: launch_id, workstream_id, and task_id from Context "job". Context "correlation_id"
// goes to corr.correlation_id (v1.1 has no scope.correlation_id). TranscriptRef is never sent.
package eventsrelay

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hollis-skunkworks/tether/internal/lifecycle"
)

// MaxBatch is the Shared Events limit of events per request.
const MaxBatch = 100

// maxBackoff caps every retry wait, Retry-After included.
const maxBackoff = 60 * time.Second

// Config enables the relay. URL is the Shared Events base URL ("/v1/events" is appended unless
// it is already there); TokenFile holds the bearer token and is read at each attempt; Host
// names this host in event ids and must not change for a journal (a new Host means new ids);
// StateFile keeps the relay cursor.
type Config struct {
	URL       string
	TokenFile string
	App       string // default "tether"
	Host      string
	StateFile string
	Batch     int           // events per request, 1..100 (default 100)
	Interval  time.Duration // poll wait when caught up (default 2s)
	Client    *http.Client  // default: 30s timeout
}

// Enabled reports whether the relay is configured.
func (c Config) Enabled() bool { return c.URL != "" && c.TokenFile != "" }

// Source is the journal the relay reads (lifecycle.Journal and lifecycle.DurableJournal
// satisfy it). When it also has HighWater() uint64, Status reports Pending.
type Source interface {
	Since(after uint64, limit int, keep func(lifecycle.Event) bool) ([]lifecycle.Entry, uint64, bool)
	Epoch() string
}

// RelayStatus is the relay's view for the host health page.
type RelayStatus struct {
	Epoch       string    `json:"epoch,omitempty"`
	LastRelayed uint64    `json:"last_relayed"`
	Pending     uint64    `json:"pending"`
	LastError   string    `json:"last_error,omitempty"`
	LastOKAt    time.Time `json:"last_ok_at,omitzero"`
	// Gap is true once the journal no longer held events the relay had not sent yet.
	Gap bool `json:"gap"`
	// Gaps counts such misses; Rejected counts events the service refused and were skipped.
	Gaps     int `json:"gaps,omitempty"`
	Rejected int `json:"rejected,omitempty"`
}

type state struct {
	Host        string `json:"host"`
	Epoch       string `json:"epoch"`
	LastRelayed uint64 `json:"last_relayed"`
	Gaps        int    `json:"gaps,omitempty"`
}

// Relay is one queued publisher.
type Relay struct {
	src   Source
	cfg   Config
	log   *slog.Logger
	url   string
	sleep func(context.Context, time.Duration) error

	mu       sync.Mutex
	st       state
	lastErr  string
	lastOK   time.Time
	rejected int
	gapKey   string // the miss already counted, so a retried step does not count it again
}

// gapNoted reports whether the miss after cur in epoch was counted, and marks it counted.
func (r *Relay) gapNoted(epoch string, cur uint64) bool {
	k := epoch + "|" + strconv.FormatUint(cur, 10)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.gapKey == k {
		return true
	}
	r.gapKey = k
	return false
}

var current atomic.Pointer[Relay]

// Run starts a relay for src and runs it until ctx is done (then it returns nil). It returns
// an error only for a configuration it cannot run with. The package Status reports on it.
func Run(ctx context.Context, src Source, cfg Config, log *slog.Logger) error {
	r, err := New(src, cfg, log)
	if err != nil {
		return err
	}
	current.Store(r)
	return r.Run(ctx)
}

// Status is the status of the relay the package Run started (zero before that).
func Status() RelayStatus {
	if r := current.Load(); r != nil {
		return r.Status()
	}
	return RelayStatus{}
}

// New checks cfg and loads the cursor from StateFile. An unreadable state file starts from the
// beginning of the journal: resent events are duplicates, never lost.
func New(src Source, cfg Config, log *slog.Logger) (*Relay, error) {
	if src == nil {
		return nil, errors.New("eventsrelay: no journal")
	}
	switch {
	case cfg.URL == "":
		return nil, errors.New("eventsrelay: URL is required")
	case cfg.TokenFile == "":
		return nil, errors.New("eventsrelay: TokenFile is required")
	case cfg.Host == "":
		return nil, errors.New("eventsrelay: Host is required (it is part of every event id)")
	case cfg.StateFile == "":
		return nil, errors.New("eventsrelay: StateFile is required")
	}
	if cfg.App == "" {
		cfg.App = "tether"
	}
	if cfg.Batch <= 0 || cfg.Batch > MaxBatch {
		cfg.Batch = MaxBatch
	}
	if cfg.Interval <= 0 {
		cfg.Interval = 2 * time.Second
	}
	if cfg.Client == nil {
		cfg.Client = &http.Client{Timeout: 30 * time.Second}
	}
	if log == nil {
		log = slog.Default()
	}
	u := strings.TrimRight(cfg.URL, "/")
	if !strings.HasSuffix(u, "/v1/events") {
		u += "/v1/events"
	}
	r := &Relay{src: src, cfg: cfg, log: log.With("component", "eventsrelay"), url: u, sleep: sleepCtx}
	raw, err := os.ReadFile(cfg.StateFile)
	switch {
	case err == nil:
		if jerr := json.Unmarshal(raw, &r.st); jerr != nil {
			r.log.Warn("relay state unreadable; starting from the oldest retained event", "file", cfg.StateFile, "err", jerr)
			r.st = state{}
		}
	case !errors.Is(err, os.ErrNotExist):
		r.log.Warn("relay state unreadable; starting from the oldest retained event", "file", cfg.StateFile, "err", err)
	}
	if r.st.Host != "" && r.st.Host != cfg.Host {
		r.log.Warn("relay host changed; event ids change with it", "was", r.st.Host, "now", cfg.Host)
	}
	r.st.Host = cfg.Host
	return r, nil
}

// Status reports the relay's progress.
func (r *Relay) Status() RelayStatus {
	r.mu.Lock()
	s := RelayStatus{Epoch: r.st.Epoch, LastRelayed: r.st.LastRelayed, LastError: r.lastErr, LastOKAt: r.lastOK,
		Gap: r.st.Gaps > 0, Gaps: r.st.Gaps, Rejected: r.rejected}
	r.mu.Unlock()
	if hw, ok := r.src.(interface{ HighWater() uint64 }); ok && r.src.Epoch() == s.Epoch {
		if h := hw.HighWater(); h > s.LastRelayed {
			s.Pending = h - s.LastRelayed
		}
	}
	return s
}

// Run relays until ctx is done.
func (r *Relay) Run(ctx context.Context) error {
	r.log.Info("relaying lifecycle events", "url", r.url, "app", r.cfg.App, "host", r.cfg.Host)
	for ctx.Err() == nil {
		more, err := r.step(ctx)
		if err != nil && ctx.Err() == nil {
			r.log.Error("relay step failed", "err", err)
		}
		if !more {
			_ = r.sleep(ctx, r.cfg.Interval)
		}
	}
	return nil
}

// step relays one batch. more is true when there may be more to send right away.
func (r *Relay) step(ctx context.Context) (more bool, err error) {
	epoch := r.src.Epoch()
	r.mu.Lock()
	if epoch != r.st.Epoch {
		if r.st.Epoch != "" {
			r.log.Warn("journal epoch changed; relaying the new log from its start", "was", r.st.Epoch, "now", epoch, "last_relayed", r.st.LastRelayed)
		}
		r.st.Epoch, r.st.LastRelayed = epoch, 0
	}
	cur := r.st.LastRelayed
	r.mu.Unlock()

	entries, last, missed := r.src.Since(cur, r.cfg.Batch, nil)
	if missed && !r.gapNoted(epoch, cur) {
		from := cur + 1
		if len(entries) > 0 {
			from = entries[0].Seq
		}
		r.log.Warn("journal no longer holds events the relay had not sent; recording a gap", "epoch", epoch, "after", cur, "resumes_at", from)
		r.mu.Lock()
		r.st.Gaps++
		r.mu.Unlock()
	}
	if len(entries) == 0 {
		if last > cur || missed {
			return false, r.advance(epoch, max(last, cur), false)
		}
		return false, nil
	}
	envs := make([][]byte, 0, len(entries))
	seqs := make([]uint64, 0, len(entries))
	for _, en := range entries {
		b, err := Envelope(r.cfg.App, r.cfg.Host, epoch, en)
		if err != nil { // cannot happen for lifecycle.Event; skip rather than wedge
			r.log.Error("event not encodable; skipped", "seq", en.Seq, "err", err)
			r.countRejected(1)
			continue
		}
		envs = append(envs, b)
		seqs = append(seqs, en.Seq)
	}
	if err := r.publish(ctx, envs, seqs); err != nil {
		return false, err
	}
	return len(entries) >= r.cfg.Batch, r.advance(epoch, last, true)
}

// advance moves the cursor and saves it.
func (r *Relay) advance(epoch string, seq uint64, ok bool) error {
	r.mu.Lock()
	if r.st.Epoch != epoch {
		r.mu.Unlock()
		return nil
	}
	r.st.LastRelayed = seq
	if ok {
		r.lastErr, r.lastOK = "", time.Now().UTC()
	}
	st := r.st
	r.mu.Unlock()
	if err := saveState(r.cfg.StateFile, st); err != nil {
		r.setErr(fmt.Sprintf("save state: %v", err))
		return err
	}
	return nil
}

func saveState(path string, st state) error {
	b, err := json.Marshal(st)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(append(b, '\n')); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

type result struct {
	ID      string `json:"id"`
	Status  string `json:"status"`
	Cursor  string `json:"cursor,omitempty"`
	Code    string `json:"code,omitempty"`
	Message string `json:"message,omitempty"`
}

type response struct {
	Results   []result `json:"results"`
	Accepted  int      `json:"accepted"`
	Duplicate int      `json:"duplicate"`
	Rejected  int      `json:"rejected"`
}

// publish sends envs until the service has answered for every one of them. It returns only
// when that is done or ctx ends.
func (r *Relay) publish(ctx context.Context, envs [][]byte, seqs []uint64) error {
	if len(envs) == 0 {
		return nil
	}
	wait := time.Second
	for {
		code, resp, retryAfter, err := r.post(ctx, envs)
		switch {
		case err == nil && code == http.StatusOK:
			r.results(resp, seqs)
			return nil
		case err == nil && (code == http.StatusBadRequest || code == http.StatusRequestEntityTooLarge ||
			(code >= 400 && code < 500 && code != http.StatusUnauthorized && code != http.StatusForbidden &&
				code != http.StatusRequestTimeout && code != http.StatusTooManyRequests)):
			// the request itself is refused: find the event by halving, skip only that one
			if len(envs) > 1 {
				h := len(envs) / 2
				if err := r.publish(ctx, envs[:h], seqs[:h]); err != nil {
					return err
				}
				return r.publish(ctx, envs[h:], seqs[h:])
			}
			r.log.Error("event refused by Shared Events; skipped", "seq", seqs[0], "status", code, "body", resp.raw)
			r.countRejected(1)
			return nil
		}
		d := wait
		if retryAfter >= 0 {
			d = retryAfter
		}
		d = min(d, maxBackoff)
		msg := fmt.Sprintf("publish: HTTP %d", code)
		if err != nil {
			msg = "publish: " + err.Error()
		}
		r.setErr(msg)
		r.log.Warn("publish failed; retrying", "err", msg, "events", len(envs), "first_seq", seqs[0], "retry_in", d)
		if err := r.sleep(ctx, d); err != nil {
			return err
		}
		wait = min(wait*2, maxBackoff)
	}
}

type postResp struct {
	response
	raw string
}

// post sends one request. retryAfter is -1 when the service did not say.
func (r *Relay) post(ctx context.Context, envs [][]byte) (code int, resp postResp, retryAfter time.Duration, err error) {
	retryAfter = -1
	tok, err := os.ReadFile(r.cfg.TokenFile)
	if err != nil {
		return 0, resp, retryAfter, fmt.Errorf("token file: %w", err)
	}
	token := strings.TrimSpace(string(tok))
	if token == "" {
		return 0, resp, retryAfter, errors.New("token file is empty")
	}
	var body bytes.Buffer
	body.WriteString(`{"events":[`)
	for i, e := range envs {
		if i > 0 {
			body.WriteByte(',')
		}
		body.Write(e)
	}
	body.WriteString(`]}`)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.url, &body)
	if err != nil {
		return 0, resp, retryAfter, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	res, err := r.cfg.Client.Do(req)
	if err != nil {
		return 0, resp, retryAfter, err
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(res.Body, 4<<20))
	retryAfter = parseRetryAfter(res.Header.Get("Retry-After"))
	if res.StatusCode != http.StatusOK {
		resp.raw = clip(oneLine(string(raw)), 300)
		return res.StatusCode, resp, retryAfter, nil
	}
	if err := json.Unmarshal(raw, &resp.response); err != nil {
		// a 200 we cannot read: the events may be stored; resending is safe (same ids)
		return 0, resp, retryAfter, fmt.Errorf("unreadable response: %w", err)
	}
	return res.StatusCode, resp, retryAfter, nil
}

// results logs what the service refused; accepted and duplicate need nothing.
func (r *Relay) results(resp postResp, seqs []uint64) {
	if len(resp.Results) != len(seqs) {
		r.log.Warn("Shared Events answered for a different number of events", "sent", len(seqs), "results", len(resp.Results))
	}
	n := 0
	for i, x := range resp.Results {
		if x.Status == "accepted" || x.Status == "duplicate" {
			continue
		}
		var seq uint64
		if i < len(seqs) {
			seq = seqs[i]
		}
		r.log.Error("event rejected by Shared Events; skipped", "id", x.ID, "seq", seq, "code", x.Code, "message", x.Message)
		n++
	}
	r.countRejected(n)
}

func (r *Relay) countRejected(n int) {
	r.mu.Lock()
	r.rejected += n
	r.mu.Unlock()
}

func (r *Relay) setErr(s string) {
	r.mu.Lock()
	r.lastErr = s
	r.mu.Unlock()
}

// parseRetryAfter reads delay-seconds or an HTTP date; -1 when absent or unreadable.
func parseRetryAfter(v string) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" {
		return -1
	}
	if n, err := strconv.Atoi(v); err == nil {
		if n < 0 {
			return -1
		}
		return min(time.Duration(n)*time.Second, maxBackoff)
	}
	if t, err := http.ParseTime(v); err == nil {
		return min(max(time.Until(t), 0), maxBackoff)
	}
	return -1
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

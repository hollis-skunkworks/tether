// Package closesignal reports the end of an agent session to Ops (D13).
//
// The harness knows an exit, a kill, a lost process or a compaction without asking a
// model. A Consumer takes those lifecycle events and calls the Ops verb
// session_close_system (or session_checkpoint for a compaction), so the system closes a
// session the agent never closed. Ops owns the decision: a session that already closed
// itself, or an incarnation an earlier decision covers, is a no-op there.
//
// Delivery is at-least-once. An event is written to a spool directory before the first
// attempt and removed only after Ops accepts it, so a host crash between the signal and
// the delivery still delivers on the next start. Sends retry with backoff.
// The consumer is off unless an Ops URL and a credential file are configured. It never
// signals for a host detach or restart that leaves agents running.
package closesignal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Kind is why a lifecycle event is reported.
type Kind string

const (
	Exit       Kind = "exit"       // the agent process ended (clean end, crash or operator stop)
	Kill       Kind = "kill"       // the agent was signalled
	Expired    Kind = "expired"    // a monitor decided the process is gone
	Supervisor Kind = "supervisor" // a supervisor closed it
	Compaction Kind = "compaction" // a checkpoint; the session stays live
	Detach     Kind = "detach"     // the host is going away and leaves agents running: never reported
)

// Event is one lifecycle fact. Session is the id the lease and Registry correlation name.
// StartedAt is the incarnation: every resume or restart has a new one.
type Event struct {
	Session       string    `json:"session"`
	Kind          Kind      `json:"kind"`
	StartedAt     time.Time `json:"started_at,omitzero"`
	LastStatus    string    `json:"last_status,omitempty"`
	TranscriptRef string    `json:"transcript_ref,omitempty"` // a restricted pointer, never content
}

// Config enables the consumer. URL is Ops' /mcp endpoint; TokenFile holds its credential
// and is read at each attempt. Actor is stated in X-Actor. SpoolDir makes delivery survive a
// restart of this process; without it only in-process retry applies.
type Config struct {
	URL, TokenFile, Actor, SpoolDir string
	Attempts                        int           // per drain pass (default 4)
	Backoff                         time.Duration // first retry delay, doubling (default 1s)
	Client                          *http.Client
	Log                             *slog.Logger
}

func (c Config) Enabled() bool { return c.URL != "" && c.TokenFile != "" }

// Consumer delivers lifecycle events to Ops.
type Consumer struct {
	cfg Config
	mu  sync.Mutex // one drain at a time
}

func New(cfg Config) *Consumer {
	if cfg.Attempts <= 0 {
		cfg.Attempts = 4
	}
	if cfg.Backoff <= 0 {
		cfg.Backoff = time.Second
	}
	if cfg.Client == nil {
		cfg.Client = &http.Client{Timeout: 45 * time.Second}
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	return &Consumer{cfg: cfg}
}

// Handle accepts one event: it spools it, then tries to deliver it, retrying with backoff.
// It returns once the event is delivered, dropped or has exhausted this pass; an
// undelivered spooled event is retried by Run.
func (c *Consumer) Handle(ctx context.Context, e Event) error {
	if !c.cfg.Enabled() || e.Kind == Detach || e.Session == "" {
		return nil
	}
	path, err := c.spool(e)
	if err != nil {
		return err
	}
	return c.deliver(ctx, e, path)
}

// Run delivers events left in the spool by an earlier process or an earlier failed pass,
// every interval, until ctx ends.
func (c *Consumer) Run(ctx context.Context, interval time.Duration) {
	if !c.cfg.Enabled() || c.cfg.SpoolDir == "" {
		return
	}
	if interval <= 0 {
		interval = 30 * time.Second
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		c.Drain(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Drain makes one pass over the spool.
func (c *Consumer) Drain(ctx context.Context) {
	files, _ := filepath.Glob(filepath.Join(c.cfg.SpoolDir, "*.json"))
	for _, f := range files {
		raw, err := os.ReadFile(f)
		var e Event
		if err != nil || json.Unmarshal(raw, &e) != nil {
			c.cfg.Log.Warn("close signal: unreadable spool entry left in place", "file", filepath.Base(f))
			continue
		}
		if err := c.deliver(ctx, e, f); err != nil {
			c.cfg.Log.Warn("close signal: not delivered yet", "session", e.Session, "kind", e.Kind, "err", err)
		}
	}
}

func (c *Consumer) spool(e Event) (string, error) {
	if c.cfg.SpoolDir == "" {
		return "", nil
	}
	raw, _ := json.Marshal(e)
	sum := sha256.Sum256(raw)
	// Named by content, so the same event handled again (a retry by the caller) is one entry.
	name := hex.EncodeToString(sum[:12]) + ".json"
	if err := os.MkdirAll(c.cfg.SpoolDir, 0o700); err != nil {
		return "", err
	}
	tmp := filepath.Join(c.cfg.SpoolDir, "."+name)
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return "", err
	}
	path := filepath.Join(c.cfg.SpoolDir, name)
	return path, os.Rename(tmp, path)
}

func (c *Consumer) deliver(ctx context.Context, e Event, spooled string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var err error
	delay := c.cfg.Backoff
	for i := 0; i < c.cfg.Attempts; i++ {
		if err = c.post(ctx, e); err == nil {
			if spooled != "" {
				_ = os.Remove(spooled)
			}
			c.cfg.Log.Info("close signal delivered", "session", e.Session, "kind", e.Kind)
			return nil
		}
		var refused *refusal
		if errors.As(err, &refused) {
			// Ops understood and said no (bad arguments): retrying cannot help. Keep the
			// evidence in the spool's rejected folder instead of looping forever.
			if spooled != "" {
				_ = os.MkdirAll(filepath.Join(c.cfg.SpoolDir, "rejected"), 0o700)
				_ = os.Rename(spooled, filepath.Join(c.cfg.SpoolDir, "rejected", filepath.Base(spooled)))
			}
			return err
		}
		if i == c.cfg.Attempts-1 {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
		delay *= 2
	}
	return err
}

type refusal struct{ msg string }

func (r *refusal) Error() string { return r.msg }

// post makes one JSON-RPC tools/call. HTTP 4xx other than 408/429, a JSON-RPC error and a
// tool error are refusals; transport errors, 5xx, 408 and 429 are retryable.
func (c *Consumer) post(ctx context.Context, e Event) error {
	raw, err := os.ReadFile(c.cfg.TokenFile)
	if err != nil {
		return err
	}
	name, args := "session_close_system", map[string]any{"session": e.Session, "reason": string(e.Kind)}
	if e.LastStatus != "" {
		args["last_status"] = e.LastStatus
	}
	if e.TranscriptRef != "" {
		args["transcript_ref"] = e.TranscriptRef
	}
	if !e.StartedAt.IsZero() {
		args["started_at"] = e.StartedAt.UTC().Format(time.RFC3339Nano)
	}
	if e.Kind == Compaction {
		name = "session_checkpoint"
		delete(args, "reason")
		delete(args, "last_status")
	}
	body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{"name": name, "arguments": args}})
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.URL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(raw)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if c.cfg.Actor != "" {
		req.Header.Set("X-Actor", c.cfg.Actor)
	}
	resp, err := c.cfg.Client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	switch {
	case resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
		return fmt.Errorf("ops: HTTP %d", resp.StatusCode)
	case resp.StatusCode/100 != 2:
		return &refusal{fmt.Sprintf("ops: HTTP %d", resp.StatusCode)}
	}
	text := strings.TrimSpace(string(out))
	if i := strings.Index(text, "data:"); i >= 0 && !strings.HasPrefix(text, "{") {
		text = strings.TrimSpace(strings.SplitN(text[i+5:], "\n", 2)[0])
	}
	var rpc struct {
		Error  json.RawMessage `json:"error"`
		Result struct {
			IsError bool `json:"isError"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(text), &rpc); err != nil {
		return fmt.Errorf("ops: unreadable reply: %w", err)
	}
	if len(rpc.Error) > 0 || rpc.Result.IsError {
		return &refusal{"ops refused " + name}
	}
	return nil
}

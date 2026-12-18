// Package opslease keeps a launched session's Ops lease alive while the session is working
// (CW-20261218-0053 #32383). On the live 0063 run the worker's lease (300 s) expired during its first
// six-minute turn, so its status_post and session_close were refused until it re-opened the lease.
//
// Ops' session_heartbeat renews "the live session lease of this credential family". The engine's
// ops_actor holder keeps a live token in the session's own family, so the runtime renews the lease
// with that token, every Interval, while the session has an active run. It never opens, re-opens or
// closes a lease: before the agent's session_open, and after a lease expired or was closed, the call
// fails, which is logged and left to the agent (Ops answers lease_expired with the remedy).
package opslease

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
	"strings"
	"sync"
	"time"
)

const protocolVersion = "2025-06-18"

// Config is the heartbeat.
type Config struct {
	URL      string        // Ops MCP endpoint the session's own tools use (e.g. http://127.0.0.1:8994/mcp)
	Interval time.Duration // default 2m (Ops leases last 5m)
	// Active lists the sessions with a run in progress.
	Active func() []string
	// TokenFile is the session's ops token file (the ops_actor holder keeps it fresh).
	TokenFile func(session string) string
	Client    *http.Client
	Log       *slog.Logger
}

// Result is the last heartbeat outcome for a session (identifiers only).
type Result struct {
	At    time.Time `json:"at"`
	OK    bool      `json:"ok"`
	Error string    `json:"error,omitempty"`
}

// Heartbeater runs the loop.
type Heartbeater struct {
	cfg  Config
	mu   sync.Mutex
	last map[string]Result
}

// New fills defaults.
func New(cfg Config) (*Heartbeater, error) {
	if cfg.URL == "" || cfg.Active == nil || cfg.TokenFile == nil {
		return nil, errors.New("opslease: url, active and token_file are required")
	}
	if cfg.Interval <= 0 {
		cfg.Interval = 2 * time.Minute
	}
	if cfg.Client == nil {
		cfg.Client = &http.Client{Timeout: 15 * time.Second}
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	return &Heartbeater{cfg: cfg, last: map[string]Result{}}, nil
}

// Last is the most recent outcome for a session.
func (h *Heartbeater) Last(session string) (Result, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	r, ok := h.last[session]
	return r, ok
}

// Run beats every Interval until ctx ends.
func (h *Heartbeater) Run(ctx context.Context) {
	t := time.NewTicker(h.cfg.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			h.Tick(ctx)
		}
	}
}

// Tick renews the lease of every session with an active run, once.
func (h *Heartbeater) Tick(ctx context.Context) {
	for _, id := range h.cfg.Active() {
		err := h.beat(ctx, id)
		r := Result{At: time.Now().UTC(), OK: err == nil}
		if err != nil {
			r.Error = clip(err.Error(), 300)
			h.cfg.Log.Info("ops lease heartbeat not renewed", "session", id, "err", r.Error)
		}
		h.mu.Lock()
		h.last[id] = r
		h.mu.Unlock()
	}
}

// beat runs one MCP exchange: initialize, notifications/initialized, tools/call session_heartbeat.
func (h *Heartbeater) beat(ctx context.Context, session string) error {
	b, err := os.ReadFile(h.cfg.TokenFile(session))
	if err != nil {
		return fmt.Errorf("ops token: %w", err)
	}
	tok := strings.TrimSpace(string(b))
	if tok == "" {
		return errors.New("ops token file is empty")
	}
	c := &rpc{url: h.cfg.URL, tok: tok, hc: h.cfg.Client}
	if _, err := c.call(ctx, "initialize", map[string]any{"protocolVersion": protocolVersion, "capabilities": map[string]any{},
		"clientInfo": map[string]any{"name": "tether-ops-lease", "version": "1"}}, false); err != nil {
		return err
	}
	if _, err := c.call(ctx, "notifications/initialized", nil, true); err != nil {
		return err
	}
	raw, err := c.call(ctx, "tools/call", map[string]any{"name": "session_heartbeat", "arguments": map[string]any{}}, false)
	if err != nil {
		return err
	}
	var res struct {
		IsError bool `json:"isError"`
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
	}
	if err := json.Unmarshal(raw, &res); err != nil {
		return fmt.Errorf("unreadable tools/call result: %w", err)
	}
	if res.IsError {
		msg := "session_heartbeat refused"
		if len(res.Content) > 0 {
			msg += ": " + res.Content[0].Text
		}
		return errors.New(msg)
	}
	return nil
}

type rpc struct {
	url, tok, session string
	hc                *http.Client
	id                int
}

func (c *rpc) call(ctx context.Context, method string, params any, notify bool) (json.RawMessage, error) {
	msg := map[string]any{"jsonrpc": "2.0", "method": method}
	if params != nil {
		msg["params"] = params
	}
	if !notify {
		c.id++
		msg["id"] = c.id
	}
	body, _ := json.Marshal(msg)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("MCP-Protocol-Version", protocolVersion)
	req.Header.Set("Authorization", "Bearer "+c.tok)
	if c.session != "" {
		req.Header.Set("Mcp-Session-Id", c.session)
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if s := resp.Header.Get("Mcp-Session-Id"); s != "" {
		c.session = s
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("ops %s: HTTP %d %s", method, resp.StatusCode, clip(strings.TrimSpace(string(raw)), 200))
	}
	if notify {
		return nil, nil
	}
	payload := raw
	if strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		payload = lastData(raw)
	}
	var out struct {
		Result json.RawMessage `json:"result"`
		Error  *struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(payload, &out); err != nil {
		return nil, fmt.Errorf("ops %s: unreadable answer", method)
	}
	if out.Error != nil {
		return nil, fmt.Errorf("ops %s: %s", method, out.Error.Message)
	}
	return out.Result, nil
}

// lastData is the last SSE data payload in raw.
func lastData(raw []byte) []byte {
	var last []byte
	for _, line := range bytes.Split(raw, []byte("\n")) {
		if d, ok := bytes.CutPrefix(bytes.TrimRight(line, "\r"), []byte("data:")); ok {
			last = bytes.TrimSpace(d)
		}
	}
	return last
}

func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

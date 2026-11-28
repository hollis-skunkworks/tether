package host

import (
	"bufio"
	"context"
	"encoding/json"
	"sort"

	chat "github.com/hollis-labs/libs/agent/chat"
)

// askMode is the ACP session mode in which a Claude agent asks before using tools.
const askMode = "default"

// SetAsk switches a session between asking before tools and the seat's own permission mode,
// at once when the agent runs, and for every later start.
func (h *Host) SetAsk(ctx context.Context, id string, ask bool) (Status, error) {
	s := h.session(id)
	if s == nil {
		return Status{}, chat.ErrNotFound
	}
	s.update(func(r *Record) { r.Ask = ask })
	s.mu.Lock()
	c, sid, seat := s.conn, s.rec.NativeRef, s.seat
	s.mu.Unlock()
	if c != nil && sid != "" {
		mode := seat.PermissionMode
		if ask {
			mode = askMode
		}
		if mode != "" {
			if _, err := c.Call(ctx, "session/set_mode", map[string]any{"sessionId": sid, "modeId": mode}, nil); err != nil {
				return s.status(), err
			}
		}
	}
	return s.status(), nil
}

// Usage sums a session's run records: what it has cost and used.
type Usage struct {
	Turns int `json:"turns"`
	// Cost is the session's cumulative cost as the agent last reported it (USD); TurnCost
	// the last turn's.
	Cost     *float64 `json:"cost"`
	TurnCost *float64 `json:"turn_cost"`
	Currency string   `json:"currency,omitempty"`
	// ContextUsed and ContextSize are the context window as of the last turn (tokens).
	ContextUsed int64 `json:"context_used,omitempty"`
	ContextSize int64 `json:"context_size,omitempty"`
	// Token totals over every turn.
	Input      int64  `json:"input_tokens"`
	Output     int64  `json:"output_tokens"`
	CacheRead  int64  `json:"cache_read_tokens"`
	CacheWrite int64  `json:"cache_write_tokens"`
	LastRunAt  string `json:"last_run_at,omitempty"`
}

// SessionUsage reads the telemetry for one session.
func (h *Host) SessionUsage(id string) (Usage, error) {
	var u Usage
	h.telMu.Lock()
	defer h.telMu.Unlock()
	files, err := h.telemetryFiles()
	if err != nil {
		return u, err
	}
	sort.Strings(files)
	for _, f := range files {
		fh, err := openTelemetry(f)
		if err != nil {
			return u, err
		}
		sc := bufio.NewScanner(fh)
		sc.Buffer(make([]byte, 1<<20), 1<<26)
		for sc.Scan() {
			var r struct {
				SessionID string   `json:"session_id"`
				EndedAt   string   `json:"ended_at"`
				TurnCost  *float64 `json:"turn_cost"`
				Usage     struct {
					Input      int64 `json:"inputTokens"`
					Output     int64 `json:"outputTokens"`
					CacheRead  int64 `json:"cachedReadTokens"`
					CacheWrite int64 `json:"cachedWriteTokens"`
				} `json:"usage"`
				Context struct {
					Used int64 `json:"used"`
					Size int64 `json:"size"`
					Cost *struct {
						Amount   float64 `json:"amount"`
						Currency string  `json:"currency"`
					} `json:"cost"`
				} `json:"context"`
			}
			if json.Unmarshal(sc.Bytes(), &r) != nil || r.SessionID != id {
				continue
			}
			u.Turns++
			u.Input += r.Usage.Input
			u.Output += r.Usage.Output
			u.CacheRead += r.Usage.CacheRead
			u.CacheWrite += r.Usage.CacheWrite
			u.TurnCost, u.LastRunAt = r.TurnCost, r.EndedAt
			if r.Context.Size > 0 {
				u.ContextUsed, u.ContextSize = r.Context.Used, r.Context.Size
			}
			if r.Context.Cost != nil {
				c := r.Context.Cost.Amount
				u.Cost, u.Currency = &c, r.Context.Cost.Currency
			}
		}
		scanErr := sc.Err()
		closeErr := fh.Close()
		if scanErr != nil {
			return u, scanErr
		}
		if closeErr != nil {
			return u, closeErr
		}
	}
	return u, nil
}

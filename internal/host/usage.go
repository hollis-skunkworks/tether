package host

import (
	"bufio"
	"context"
	"encoding/json"
	"sort"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
)

// SetAsk switches a session between asking before tools and the seat's own permission mode,
// at once when the agent runs, and for every later start.
func (h *Host) SetAsk(ctx context.Context, id string, ask bool) (Status, error) {
	s := h.session(id)
	if s == nil {
		return Status{}, chat.ErrNotFound
	}
	done, err := s.beginLifecycle(false)
	if err != nil {
		return s.status(), err
	}
	defer done()
	s.update(func(r *Record) { r.Ask = ask })
	s.mu.Lock()
	c, sid, seat := s.conn, s.rec.NativeRef, s.seat
	s.mu.Unlock()
	if c != nil && sid != "" {
		mode := seat.PermissionMode
		if p := profileFor(seat.ACP.Adapter); ask && p.AskMode != "" {
			mode = p.AskMode
		}
		if mode != "" {
			if _, err := c.Call(ctx, "session/set_mode", map[string]any{"sessionId": sid, "modeId": mode}, nil); err != nil {
				return s.status(), err
			}
		}
	}
	return s.status(), nil
}

// Usage sums run records: what a session (or a seat, over a period) has cost and used.
type Usage struct {
	Turns int `json:"turns"`
	// Cost is the session's cumulative cost as the agent last reported it (USD); TurnCost
	// the last turn's. Session usage only.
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
	// Adapter is the runtime the runs used (claude, codex), from the last run.
	Adapter string `json:"adapter,omitempty"`
	// Models splits the tokens by the model that used them (the agent's model_usage when it
	// reports one, else the seat's model), for pricing per model.
	Models []ModelTokens `json:"models,omitempty"`
}

// ModelTokens is one model's share of a Usage.
type ModelTokens struct {
	Model      string `json:"model"`
	Turns      int    `json:"turns"`
	Input      int64  `json:"input_tokens"`
	Output     int64  `json:"output_tokens"`
	CacheRead  int64  `json:"cache_read_tokens"`
	CacheWrite int64  `json:"cache_write_tokens"`
}

// runLine is the part of a telemetry record usage reads.
type runLine struct {
	SessionID string   `json:"session_id"`
	Seat      string   `json:"seat_id"`
	Model     string   `json:"model"`
	EndedAt   string   `json:"ended_at"`
	TurnCost  *float64 `json:"turn_cost"`
	Backend   struct {
		Adapter string `json:"adapter"`
	} `json:"backend"`
	Usage      tokenCounts `json:"usage"`
	ModelUsage []struct {
		Model  string `json:"model"`
		Tokens struct {
			Input      int64 `json:"inputTokens"`
			Output     int64 `json:"outputTokens"`
			CacheRead  int64 `json:"cachedInputTokens"`
			CacheWrite int64 `json:"cachedWriteTokens"`
		} `json:"token_count"`
	} `json:"model_usage"`
	Context struct {
		Used int64 `json:"used"`
		Size int64 `json:"size"`
		Cost *struct {
			Amount   float64 `json:"amount"`
			Currency string  `json:"currency"`
		} `json:"cost"`
	} `json:"context"`
}

type tokenCounts struct {
	Input      int64 `json:"inputTokens"`
	Output     int64 `json:"outputTokens"`
	CacheRead  int64 `json:"cachedReadTokens"`
	CacheWrite int64 `json:"cachedWriteTokens"`
}

// add counts one run into u.
func (u *Usage) add(r runLine, session bool) {
	u.Turns++
	u.Input += r.Usage.Input
	u.Output += r.Usage.Output
	u.CacheRead += r.Usage.CacheRead
	u.CacheWrite += r.Usage.CacheWrite
	u.LastRunAt = r.EndedAt
	if r.Backend.Adapter != "" {
		u.Adapter = r.Backend.Adapter
	}
	if session {
		u.TurnCost = r.TurnCost
		if r.Context.Size > 0 {
			u.ContextUsed, u.ContextSize = r.Context.Used, r.Context.Size
		}
		if r.Context.Cost != nil {
			c := r.Context.Cost.Amount
			u.Cost, u.Currency = &c, r.Context.Cost.Currency
		}
	}
	model := func(name string) *ModelTokens {
		for i := range u.Models {
			if u.Models[i].Model == name {
				return &u.Models[i]
			}
		}
		u.Models = append(u.Models, ModelTokens{Model: name})
		return &u.Models[len(u.Models)-1]
	}
	if len(r.ModelUsage) == 0 {
		m := model(r.Model)
		m.Turns++
		m.Input += r.Usage.Input
		m.Output += r.Usage.Output
		m.CacheRead += r.Usage.CacheRead
		m.CacheWrite += r.Usage.CacheWrite
		return
	}
	for _, mu := range r.ModelUsage {
		m := model(firstNonEmptyStr(mu.Model, r.Model))
		m.Turns++
		m.Input += mu.Tokens.Input
		m.Output += mu.Tokens.Output
		m.CacheRead += mu.Tokens.CacheRead
		m.CacheWrite += mu.Tokens.CacheWrite
	}
}

// scanRuns calls fn for every telemetry record, oldest file first.
func (h *Host) scanRuns(fn func(runLine)) error {
	h.telMu.Lock()
	defer h.telMu.Unlock()
	files, err := h.telemetryFiles()
	if err != nil {
		return err
	}
	sort.Strings(files)
	for _, f := range files {
		fh, err := openTelemetry(f)
		if err != nil {
			return err
		}
		sc := bufio.NewScanner(fh)
		sc.Buffer(make([]byte, 1<<20), 1<<26)
		for sc.Scan() {
			var r runLine
			if json.Unmarshal(sc.Bytes(), &r) == nil {
				fn(r)
			}
		}
		scanErr := sc.Err()
		closeErr := fh.Close()
		if scanErr != nil {
			return scanErr
		}
		if closeErr != nil {
			return closeErr
		}
	}
	return nil
}

// SessionUsage reads the telemetry for one session.
func (h *Host) SessionUsage(id string) (Usage, error) {
	var u Usage
	err := h.scanRuns(func(r runLine) {
		if r.SessionID == id {
			u.add(r, true)
		}
	})
	return u, err
}

// SeatsUsage sums every seat's runs that ended at or after since (zero: all), by seat id.
func (h *Host) SeatsUsage(since time.Time) (map[string]*Usage, error) {
	out := map[string]*Usage{}
	err := h.scanRuns(func(r runLine) {
		if r.Seat == "" {
			return
		}
		if !since.IsZero() {
			t, err := time.Parse(time.RFC3339Nano, r.EndedAt)
			if err != nil || t.Before(since) {
				return
			}
		}
		u := out[r.Seat]
		if u == nil {
			u = &Usage{}
			out[r.Seat] = u
		}
		u.add(r, false)
	})
	return out, err
}

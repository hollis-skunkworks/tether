package host

import (
	"encoding/json"
	"os"
	"path/filepath"
	"time"

	"github.com/hollis-skunkworks/seat-host/internal/pipeline"
	"github.com/hollis-skunkworks/seat-host/internal/seats"
)

// RunRecord is one turn's telemetry, schema seathost.run/1 (design §8).
type RunRecord struct {
	Pipeline   pipeline.Stats  `json:"pipeline"`
	Schema     string          `json:"schema"`
	RunID      string          `json:"run_id"`
	SessionID  string          `json:"session_id"`
	ACPSession string          `json:"acp_session,omitempty"`
	Seat       string          `json:"seat_id"`
	Host       string          `json:"host"`
	Backend    json.RawMessage `json:"backend"`
	Model      string          `json:"model,omitempty"`
	Effort     string          `json:"effort,omitempty"`
	SeatLock   json.RawMessage `json:"seat_lock,omitempty"`
	StartedAt  time.Time       `json:"started_at"`
	EndedAt    time.Time       `json:"ended_at"`
	TTFTMS     *int64          `json:"ttft_ms"`
	DurationMS int64           `json:"duration_ms"`
	Outcome    string          `json:"outcome"`
	StopReason string          `json:"stop_reason,omitempty"`
	Error      string          `json:"error,omitempty"`
	Cancelled  bool            `json:"interrupted"`
	Usage      json.RawMessage `json:"usage"`
	ModelUsage json.RawMessage `json:"model_usage,omitempty"`
	Context    json.RawMessage `json:"context,omitempty"` // last usage_update: used, size, cumulative session cost
	// TurnCost is this turn's cost: the session's cumulative cost now minus before the turn
	// (null when either is unknown; the whole cumulative cost when the counter restarted).
	TurnCost *float64 `json:"turn_cost"`
	// SurfaceTools are the Surface tools the session was granted.
	SurfaceTools []string       `json:"surface_tools,omitempty"`
	Tools        []*toolRec     `json:"tools"`
	Approvals    []*approvalRec `json:"approvals"`
}

func (h *Host) writeRun(rec Record, seat seats.Seat, agentInfo json.RawMessage, t *turn) {
	t.mu.Lock()
	end := time.Now()
	r := RunRecord{
		Schema: "seathost.run/1", RunID: t.runID, SessionID: rec.ID, ACPSession: t.sid, Seat: rec.Seat,
		Model: seat.Model, Effort: seat.Effort, SeatLock: seat.LockJSON,
		StartedAt: t.started.UTC(), EndedAt: end.UTC(), DurationMS: end.Sub(t.started).Milliseconds(),
		Outcome: t.outcome, StopReason: t.stopReason, Error: t.errMsg, Cancelled: t.cancelled,
		Usage: nullIfEmpty(t.usage), Context: t.usageUpd, Tools: []*toolRec{}, Approvals: t.approvals,
	}
	if !t.firstToken.IsZero() {
		ms := t.firstToken.Sub(t.started).Milliseconds()
		r.TTFTMS = &ms
	}
	if len(t.quota) > 0 {
		var q struct {
			ModelUsage json.RawMessage `json:"model_usage"`
		}
		if json.Unmarshal(t.quota, &q) == nil {
			r.ModelUsage = q.ModelUsage
		}
	}
	for _, id := range t.toolOrder {
		r.Tools = append(r.Tools, t.tools[id])
	}
	if r.Approvals == nil {
		r.Approvals = []*approvalRec{}
	}
	t.mu.Unlock()
	if cur := t.cumulativeCost(); cur != nil {
		d := *cur // a new session (or the agent's counter restarted): the cumulative is this turn's share
		if t.prevCost != nil && *cur >= *t.prevCost {
			d = *cur - *t.prevCost
		}
		r.TurnCost = &d
	}
	if t.s != nil {
		t.s.mu.Lock()
		r.SurfaceTools = t.s.mcpTools
		t.s.mu.Unlock()
	}
	r.Host, _ = os.Hostname()
	r.Backend, _ = json.Marshal(map[string]any{"kind": "acp", "adapter": seat.ACP.Adapter, "protocol": seat.ACP.Protocol, "agent": agentInfo})

	r.Pipeline = t.pipeline.Stats()
	r.Pipeline.AllowlistDenials = t.pipelineDenials.Load()
	b, err := json.Marshal(r)
	if err != nil {
		return
	}
	h.telMu.Lock()
	defer h.telMu.Unlock()
	p := filepath.Join(h.cfg.Root, "telemetry", end.UTC().Format("2006-01-02")+".jsonl")
	f, err := os.OpenFile(p, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		h.log.Error("telemetry", "err", err)
		return
	}
	defer func() { _ = f.Close() }()
	_, _ = f.Write(append(b, '\n'))
}

func nullIfEmpty(b json.RawMessage) json.RawMessage {
	if len(b) == 0 {
		return json.RawMessage("null")
	}
	return b
}

// usageContext deliberately excludes provider metadata, including subagent reports.
func usageContext(raw json.RawMessage) json.RawMessage {
	var u struct {
		Used *int64 `json:"used,omitempty"`
		Size *int64 `json:"size,omitempty"`
		Cost *struct {
			Amount   float64 `json:"amount"`
			Currency string  `json:"currency"`
		} `json:"cost,omitempty"`
	}
	if json.Unmarshal(raw, &u) != nil {
		return nil
	}
	b, _ := json.Marshal(u)
	return b
}

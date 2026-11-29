package host

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Usage splits tokens by model (model_usage when the agent reports it, else the seat's model)
// and sums seats over a period.
func TestUsageByModelAndSeat(t *testing.T) {
	h := testHost(t)
	dir := filepath.Join(h.cfg.Root, "telemetry")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	lines := `{"session_id":"s1","seat_id":"skills","model":"opus","ended_at":"2026-11-28T10:00:00Z","backend":{"adapter":"claude"},"usage":{"inputTokens":10,"outputTokens":100,"cachedReadTokens":1000,"cachedWriteTokens":50},"model_usage":[{"model":"claude-opus-5-5","token_count":{"inputTokens":8,"outputTokens":90,"cachedInputTokens":900,"cachedWriteTokens":40}},{"model":"claude-haiku-5-5","token_count":{"inputTokens":2,"outputTokens":10,"cachedInputTokens":100,"cachedWriteTokens":10}}]}
{"session_id":"s1","seat_id":"skills","model":"opus","ended_at":"2026-11-28T12:00:00Z","backend":{"adapter":"claude"},"usage":{"inputTokens":1,"outputTokens":1,"cachedReadTokens":0,"cachedWriteTokens":0},"model_usage":[{"model":"claude-opus-5-5","token_count":{"inputTokens":1,"outputTokens":1}}]}
{"session_id":"s2","seat_id":"coder","model":"gpt-6.2-sol","ended_at":"2026-11-28T12:30:00Z","backend":{"adapter":"codex"},"usage":{"inputTokens":5,"outputTokens":7,"cachedReadTokens":3,"cachedWriteTokens":0}}
not json
`
	if err := os.WriteFile(filepath.Join(dir, "2026-11-28.jsonl"), []byte(lines), 0o600); err != nil {
		t.Fatal(err)
	}
	u, err := h.SessionUsage("s1")
	if err != nil {
		t.Fatal(err)
	}
	if u.Turns != 2 || u.Adapter != "claude" || len(u.Models) != 2 || u.Models[0].Model != "claude-opus-5-5" || u.Models[0].Output != 91 || u.Models[0].Turns != 2 {
		t.Fatalf("session usage: %+v", u)
	}
	all, err := h.SeatsUsage(time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if all["coder"] == nil || all["coder"].Models[0].Model != "gpt-6.2-sol" || all["coder"].Adapter != "codex" || all["coder"].Cost != nil {
		t.Fatalf("codex seat: %+v", all["coder"])
	}
	late, err := h.SeatsUsage(time.Date(2026, 11, 28, 11, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if late["skills"].Turns != 1 || late["skills"].Output != 1 {
		t.Fatalf("since: %+v", late["skills"])
	}
}

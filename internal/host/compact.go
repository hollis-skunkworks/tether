package host

import (
	"context"
	"strings"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
)

// compactEvery is how often the conversations' logs are compacted.
const compactEvery = time.Hour

// compactLoop keeps the chat log small: finished runs' streaming deltas and the runner's raw
// ACP echoes (activity kinds "acp.*", which no client draws) are deleted. What a client
// draws does not change (chat.Service.Compact).
func (h *Host) compactLoop(stop chan struct{}) {
	t := time.NewTimer(2 * time.Minute) // first pass soon after start, then hourly
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			h.compactAll(context.Background())
			if err := h.compressTelemetry(time.Now()); err != nil {
				h.log.Warn("compress telemetry", "err", err)
			}
			t.Reset(compactEvery)
		}
	}
}

func (h *Host) compactAll(ctx context.Context) int {
	if h.svc == nil {
		return 0
	}
	h.mu.Lock()
	var convs []string
	for _, s := range h.sessions {
		if r := s.record(); r.ConversationID != "" {
			convs = append(convs, r.ConversationID)
		}
	}
	h.mu.Unlock()
	total := 0
	for _, c := range convs {
		n, err := h.svc.Compact(ctx, c, chat.CompactOptions{DropActivity: func(kind string) bool { return strings.HasPrefix(kind, "acp.") }})
		if err != nil {
			h.log.Warn("compact conversation", "conversation", c, "err", err)
			continue
		}
		total += n
	}
	if total > 0 {
		h.log.Info("compacted chat logs", "records", total)
	}
	return total
}

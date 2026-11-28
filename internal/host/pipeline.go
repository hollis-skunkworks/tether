package host

import (
	"context"
	"strings"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
	"github.com/hollis-skunkworks/seat-host/internal/acp"
)

// denyContextTool runs before standing grants. Native tools that never ask the
// host remain advisory. An unidentified request is denied while the hard list
// is enabled: display titles are not stable tool identities.
func (t *turn) denyContextTool(m *acp.Message) bool {
	p := t.s.h.pipeline
	if !p.HardTools() {
		return false
	}
	b := p.Policy()
	if b.ActiveContext.ToolsOnly == nil {
		return false
	}
	t.mu.Lock()
	name, _ := t.permissionTool(m.Params)
	t.mu.Unlock()
	canonical := name
	if prefix := "mcp__" + t.s.h.cfg.SurfaceName + "__"; strings.HasPrefix(name, prefix) {
		canonical = strings.TrimPrefix(name, prefix)
	}
	if canonical != "" && b.Allows(canonical) {
		return false
	}
	if name == "" {
		name = "unknown"
	}
	rec := t.s.record()
	t.recordPipelineDenial()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := p.Deny(ctx, rec.Seat, rec.ID, t.runID, name, "native-permission", b); err != nil {
		t.s.h.log.Error("allowlist audit failed", "tool", name, "session", rec.ID, "err", err)
	}
	reason := "denied by active_context.tools_only: " + name
	if err := t.Answer(ctx, approvalKey(m.ID), chat.Decision{Allow: false, Reason: reason}); err != nil {
		t.s.h.log.Error("allowlist deny response", "err", err)
	}
	return true
}

func (t *turn) recordPipelineDenial() { t.pipelineDenials.Add(1); t.pipeline.Denied() }

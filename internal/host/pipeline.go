package host

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
	"github.com/hollis-skunkworks/seat-host/internal/acp"
	"github.com/hollis-skunkworks/seat-host/internal/pipeline"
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
	rec := t.s.record()
	snapshot := b.Resolve(rec.Seat, rec.ID, time.Now()).Snapshot
	if !snapshot.ToolsRestricted {
		return false
	}
	t.mu.Lock()
	name, _ := t.permissionTool(m.Params)
	var request struct {
		ToolCall struct {
			ID string `json:"toolCallId"`
		} `json:"toolCall"`
	}
	_ = json.Unmarshal(m.Params, &request)
	t.mu.Unlock()
	canonical := name
	if prefix := "mcp__" + t.s.h.cfg.SurfaceName + "__"; strings.HasPrefix(name, prefix) {
		canonical = strings.TrimPrefix(name, prefix)
	}
	if canonical != "" && snapshot.AllowsTool(canonical, b.Floor) {
		return false
	}
	if name == "" {
		name = "unknown"
	}
	t.recordPipelineDenial()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	transport := "native"
	if strings.HasPrefix(name, "mcp__") {
		transport = "external-mcp"
	}
	if err := p.Deny(ctx, rec.Seat, rec.ID, t.runID, name, transport, b, pipeline.DenialDetails{SnapshotID: snapshot.ID, Conversation: rec.ConversationID, Call: request.ToolCall.ID, Enforcement: "permission-deny"}); err != nil {
		t.s.h.log.Error("allowlist audit failed", "tool", name, "session", rec.ID, "err", err)
	}
	reason := "denied by active_context.tools_only: " + name
	if err := t.Answer(ctx, approvalKey(m.ID), chat.Decision{Allow: false, Reason: reason}); err != nil {
		t.s.h.log.Error("allowlist deny response", "err", err)
	}
	return true
}

func (t *turn) recordPipelineDenial() { t.pipelineDenials.Add(1); t.pipeline.Denied() }
